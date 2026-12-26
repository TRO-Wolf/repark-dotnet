using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static bool CanUseStringGroupAggregate(Schema schema, int[] keys, Metric[] metrics)
    {
        if (keys.Length is not (1 or 2) || metrics.Length == 0) return false;
        foreach (int k in keys)
            if (schema[k].DataType is not StringType) return false;
        foreach (var m in metrics)
        {
            if (m.Order >= 0) return false;
            if (m.Kind == AggregateKind.Count) continue;
            var t = schema[m.Input].DataType;
            bool ok = m.Kind switch
            {
                AggregateKind.Sum or AggregateKind.Avg => t is Int32Type or Int64Type or FloatType or DoubleType,
                AggregateKind.Min or AggregateKind.Max => t is Int32Type or Int64Type or FloatType or DoubleType or Date32Type or TimestampType,
                _ => false
            };
            if (!ok) return false;
        }
        return true;
    }

    private static Relation StringGroupAggregate(Relation input, int[] keys, Metric[] metrics, Schema outputSchema,
        EngineOptions options)
    {
        return new Relation(outputSchema, Read) { UniqueKey = keys.Length == 1 ? 0 : null };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Hash aggregate");
            int window = Math.Min(Math.Max(1, options.BatchSize), 4096);
            memory.Reserve(24L + (long)sizeof(int) * window);
            int[] groupIds = new int[window];
            using var table = new StringGroupTable(input.Schema, keys, metrics, options, memory,
                maxGroups: options.MaxStateRows, allowanceBytes: long.MaxValue);
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    ct.ThrowIfCancellationRequested();
                    if (batch.Length == 0) continue;
                    table.AddBatch(batch, groupIds, ct);
                }
            }
            foreach (var outBatch in table.Emit(outputSchema, options.BatchSize, ct))
                yield return outBatch;
        }
    }

    private static IEnumerable<RecordBatch> AdaptiveStringGroupAggregate(
        Relation input, int[] keys, Metric[] metrics, Schema outputSchema, EngineOptions options,
        Func<Relation, EngineOptions, CancellationToken, IEnumerable<RecordBatch>> ordered, CancellationToken ct)
    {
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("Adaptive aggregate");
        int capacity = Math.Min(4096, options.MaxStateRows / 16);
        long allowance = Math.Min(8L << 20, memory.AvailableBytes / 16);
        long worstCase = GroupStateBytes(metrics.Length);
        int window = (int)Math.Min(Math.Min(options.BatchSize, 4096), allowance / 32);
        long scratchBytes = 48L + 2L * sizeof(int) * window;
        StringGroupTable? table = capacity > 0 && window > 0 && allowance >= Math.Max(4096L, worstCase * 2) &&
            allowance > scratchBytes
            ? StringGroupTable.TryCreate(input.Schema, keys, metrics, options, memory,
                maxGroups: capacity, allowanceBytes: allowance - scratchBytes)
            : null;
        if (table is null || !memory.TryReserve(scratchBytes))
        {
            table?.Dispose();
            memory.Dispose();
            foreach (var batch in ordered(input, options, ct)) yield return batch;
            yield break;
        }

        using var ownedTable = table;
        int[] groupIds = new int[window];
        int[] overflow = new int[window];
        long residentRows = 0, overflowRows = 0;

        var remainder = new Relation(input.Schema, SelectOverflow);
        var limits = options with
        {
            MaxStateRows = options.MaxStateRows - capacity,
            AdaptiveAggregation = false
        };
        foreach (var batch in ordered(remainder, limits, ct))
            yield return batch;

        foreach (var outBatch in ownedTable.Emit(outputSchema, options.BatchSize, ct))
            yield return outBatch;

        IEnumerable<RecordBatch> SelectOverflow(CancellationToken token)
        {
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                if (batch.Length == 0) continue;
                for (int offset = 0; offset < batch.Length; offset += window)
                {
                    token.ThrowIfCancellationRequested();
                    int chunkLen = Math.Min(window, batch.Length - offset);
                    int ovfCount = ownedTable.AddBatchAdaptive(batch, offset, chunkLen, groupIds, overflow, token);
                    residentRows += chunkLen - ovfCount;
                    overflowRows += ovfCount;
                    if (ovfCount == 0) continue;
                    if (ovfCount == chunkLen)
                        yield return owner.Slice(offset, chunkLen);
                    else if (overflow[ovfCount - 1] - overflow[0] == ovfCount - 1)
                        yield return owner.Slice(overflow[0], ovfCount);
                    else
                        yield return BatchViews.Build(input.Schema, ovfCount,
                            c => ArrowValues.Gather(batch.Column(c), overflow.AsSpan(0, ovfCount), token));
                }
            }
            resources.RecordAggregation(ownedTable.GroupCount, residentRows, overflowRows, 0);
        }
    }

    private sealed class StringGroupTable : IDisposable
    {
        private readonly int[] keyColumns;
        private readonly bool twoKeys;
        private readonly Metric[] metrics;
        private readonly EngineOptions options;
        private readonly ResourceAccount memory;
        private readonly int maxGroups;
        private readonly long allowanceBytes;
        private readonly MetricState[] states;

        private struct KeyEntry
        {
            public uint Hash;
            public int Off0;
            public int Len0; // -1 = SQL NULL
            public int Off1;
            public int Len1; // -1 = SQL NULL
        }

        private int[] buckets;
        private KeyEntry[] entries;
        private byte[] keyArena;
        private int arenaUsed;
        private int groupCount;
        private bool frozen;
        private long reservedBytes;

        internal int GroupCount => groupCount;

        internal StringGroupTable(Schema schema, int[] keys, Metric[] metrics, EngineOptions options,
            ResourceAccount memory, int maxGroups, long allowanceBytes)
            : this(schema, keys, metrics, options, memory, maxGroups, allowanceBytes,
                Math.Clamp(maxGroups, 1, 64),
                (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(4, Math.Clamp(maxGroups, 1, 64) * 2)),
                Math.Min(1024, Math.Max(64, Math.Clamp(maxGroups, 1, 64) * 32)),
                preReserved: 0)
        {
        }

        private StringGroupTable(Schema schema, int[] keys, Metric[] metrics, EngineOptions options,
            ResourceAccount memory, int maxGroups, long allowanceBytes,
            int initialCap, int initialBuckets, int initialArena, long preReserved)
        {
            keyColumns = keys;
            twoKeys = keys.Length == 2;
            this.metrics = metrics;
            this.options = options;
            this.memory = memory;
            this.maxGroups = maxGroups;
            this.allowanceBytes = allowanceBytes;

            long initialFootprint = EstimateTableFootprint(initialBuckets, initialCap, initialArena, metrics, schema);
            if (preReserved > 0)
                reservedBytes = preReserved;
            else
                ReserveDelta(initialFootprint);

            buckets = new int[initialBuckets];
            buckets.AsSpan().Fill(-1);
            entries = new KeyEntry[initialCap];
            keyArena = new byte[initialArena];
            states = new MetricState[metrics.Length];
            for (int i = 0; i < metrics.Length; i++)
                states[i] = new MetricState(metrics[i], metrics[i].Input >= 0 ? schema[metrics[i].Input].DataType : null, initialCap);
        }

        internal static StringGroupTable? TryCreate(Schema schema, int[] keys, Metric[] metrics, EngineOptions options,
            ResourceAccount memory, int maxGroups, long allowanceBytes)
        {
            int initialCap = Math.Clamp(maxGroups, 1, 64);
            while (true)
            {
                int initialBuckets = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(4, initialCap * 2));
                int initialArena = Math.Min(1024, Math.Max(64, initialCap * 32));
                long footprint = EstimateTableFootprint(initialBuckets, initialCap, initialArena, metrics, schema);
                if (footprint <= allowanceBytes)
                {
                    if (!memory.TryReserve(footprint)) return null;
                    return new StringGroupTable(schema, keys, metrics, options, memory, maxGroups, allowanceBytes,
                        initialCap, initialBuckets, initialArena, preReserved: footprint);
                }
                if (initialCap <= 4) return null;
                initialCap = Math.Max(4, initialCap / 2);
            }
        }

        private static long EstimateTableFootprint(int bucketCap, int entryCap, int arenaCap, Metric[] metrics, Schema schema)
        {
            long total = (long)bucketCap * sizeof(int)
                + (long)entryCap * Unsafe.SizeOf<KeyEntry>()
                + arenaCap;
            for (int i = 0; i < metrics.Length; i++)
            {
                total += (long)entryCap * sizeof(long);
                var m = metrics[i];
                if (m.Kind == AggregateKind.Count) continue;
                if (m.Kind is AggregateKind.Sum or AggregateKind.Avg)
                    total += (long)entryCap * sizeof(double);
                else
                {
                    var t = schema[m.Input].DataType;
                    total += (long)entryCap * (t is DoubleType or Int64Type or TimestampType ? sizeof(double) : sizeof(int));
                }
            }
            return total;
        }

        private bool TryReserveDelta(long target)
        {
            long delta = target - reservedBytes;
            if (delta <= 0) return true;
            if (target > allowanceBytes) return false;
            if (allowanceBytes < long.MaxValue)
            {
                if (!memory.TryReserve(delta)) return false;
            }
            else
            {
                memory.Reserve(delta);
            }
            reservedBytes = target;
            return true;
        }

        private void ReserveDelta(long target)
        {
            long delta = target - reservedBytes;
            if (delta <= 0) return;
            memory.Reserve(delta);
            reservedBytes = target;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint HashBytes(ReadOnlySpan<byte> bytes)
        {
            // Fast unrolled FNV-1a / Murmur-style finalizer over raw UTF-8 slice
            ulong h = 14695981039346656037UL ^ (ulong)bytes.Length;
            int i = 0;
            if (bytes.Length >= 8)
            {
                ref byte b0 = ref MemoryMarshal.GetReference(bytes);
                for (; i <= bytes.Length - 8; i += 8)
                {
                    ulong chunk = Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref b0, i));
                    h = (h ^ chunk) * 1099511628211UL;
                }
            }
            for (; i < bytes.Length; i++)
                h = (h ^ bytes[i]) * 1099511628211UL;
            h ^= h >> 33;
            h *= 0xff51afd7ed558ccdUL;
            h ^= h >> 33;
            return (uint)h;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint HashKey(bool null0, ReadOnlySpan<byte> b0, bool null1, ReadOnlySpan<byte> b1, bool two)
        {
            uint h0 = null0 ? 0x9E3779B9u : HashBytes(b0);
            if (!two) return h0;
            uint h1 = null1 ? 0x85EBCA6Bu : HashBytes(b1);
            return BitOperations.RotateLeft(h0, 13) ^ (h1 * 0xC2B2AE35u);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool KeyEquals(in KeyEntry entry, bool null0, ReadOnlySpan<byte> b0, bool null1, ReadOnlySpan<byte> b1)
        {
            if (null0)
            {
                if (entry.Len0 >= 0) return false;
            }
            else
            {
                if (entry.Len0 != b0.Length || !keyArena.AsSpan(entry.Off0, entry.Len0).SequenceEqual(b0))
                    return false;
            }
            if (!twoKeys) return true;
            if (null1) return entry.Len1 < 0;
            return entry.Len1 == b1.Length && keyArena.AsSpan(entry.Off1, entry.Len1).SequenceEqual(b1);
        }

        private int FindOrAdd(bool null0, ReadOnlySpan<byte> b0, bool null1, ReadOnlySpan<byte> b1, bool allowSpillFreeze)
        {
            uint hash = HashKey(null0, b0, null1, b1, twoKeys);
            int mask = buckets.Length - 1;
            int slot = (int)(hash & (uint)mask);
            while (true)
            {
                int idx = buckets[slot];
                if (idx < 0) break;
                ref readonly var entry = ref entries[idx];
                if (entry.Hash == hash && KeyEquals(in entry, null0, b0, null1, b1))
                    return idx;
                slot = (slot + 1) & mask;
            }

            if (frozen) return -1;
            if (groupCount >= maxGroups)
            {
                if (allowSpillFreeze) { frozen = true; return -1; }
                GuardState("Hash aggregate", groupCount + 1L, options);
            }

            long addBytes = (null0 ? 0L : b0.Length) + (twoKeys && !null1 ? b1.Length : 0L);
            long requiredArena = (long)arenaUsed + addBytes;
            bool needArenaGrow = requiredArena > keyArena.Length;
            bool needEntryGrow = groupCount >= entries.Length;
            bool needBucketGrow = (groupCount + 1L) * 10L >= (long)buckets.Length * 7L;
            if (needArenaGrow || needEntryGrow || needBucketGrow)
            {
                if (!TryGrow(requiredArena, needEntryGrow, needBucketGrow, allowSpillFreeze))
                {
                    frozen = true;
                    return -1;
                }
                // Re-find bucket slot after rehash
                mask = buckets.Length - 1;
                slot = (int)(hash & (uint)mask);
                while (buckets[slot] >= 0) slot = (slot + 1) & mask;
            }

            int id = groupCount++;
            int off0 = 0, len0 = -1, off1 = 0, len1 = -1;
            if (!null0)
            {
                off0 = arenaUsed;
                len0 = b0.Length;
                b0.CopyTo(keyArena.AsSpan(off0, len0));
                arenaUsed += len0;
            }
            if (twoKeys && !null1)
            {
                off1 = arenaUsed;
                len1 = b1.Length;
                b1.CopyTo(keyArena.AsSpan(off1, len1));
                arenaUsed += len1;
            }
            entries[id] = new KeyEntry { Hash = hash, Off0 = off0, Len0 = len0, Off1 = off1, Len1 = len1 };
            buckets[slot] = id;
            return id;
        }

        private bool TryGrow(long requiredArena, bool growEntries, bool growBuckets, bool allowFreeze)
        {
            const int MaxPowerOfTwoBuckets = 1 << 30;
            if (requiredArena > System.Array.MaxLength)
            {
                if (allowFreeze) return false;
                throw new StateLimitException("Hash aggregate string key arena exceeded maximum array capacity.");
            }
            long newArenaCap = keyArena.Length;
            while (newArenaCap < requiredArena)
            {
                long doubled = newArenaCap * 2;
                newArenaCap = doubled > System.Array.MaxLength ? System.Array.MaxLength : doubled;
            }

            int newEntryCap = entries.Length;
            if (growEntries)
            {
                long doubled = (long)entries.Length * 2;
                long capped = Math.Min(maxGroups, System.Array.MaxLength);
                newEntryCap = (int)Math.Min(doubled, capped);
                if (newEntryCap <= groupCount)
                {
                    if (allowFreeze) return false;
                    throw new StateLimitException("Hash aggregate exceeded maximum group entry capacity.");
                }
            }

            int newBucketCap = buckets.Length;
            if (growBuckets)
            {
                long doubled = (long)buckets.Length * 2;
                if (doubled > MaxPowerOfTwoBuckets)
                {
                    if (allowFreeze) return false;
                    throw new StateLimitException("Hash aggregate bucket table exceeded maximum array capacity.");
                }
                newBucketCap = (int)doubled;
            }

            long target = (long)newBucketCap * sizeof(int)
                + (long)newEntryCap * Unsafe.SizeOf<KeyEntry>()
                + newArenaCap;
            foreach (var s in states) target += s.ProjectedByteSize(newEntryCap);

            if (allowFreeze)
            {
                if (!TryReserveDelta(target)) return false;
            }
            else
            {
                ReserveDelta(target);
            }

            if (newArenaCap != keyArena.Length)
                System.Array.Resize(ref keyArena, (int)newArenaCap);
            if (growEntries)
            {
                System.Array.Resize(ref entries, newEntryCap);
                foreach (var s in states) s.Grow(newEntryCap);
            }
            if (growBuckets)
            {
                var next = new int[newBucketCap];
                next.AsSpan().Fill(-1);
                int mask = newBucketCap - 1;
                for (int i = 0; i < groupCount; i++)
                {
                    int s = (int)(entries[i].Hash & (uint)mask);
                    while (next[s] >= 0) s = (s + 1) & mask;
                    next[s] = i;
                }
                buckets = next;
            }
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal void AddBatch(RecordBatch batch, int[] groupIds, CancellationToken ct)
        {
            int totalLen = batch.Length;
            var k0 = (StringArray)batch.Column(keyColumns[0]);
            var k1 = twoKeys ? (StringArray)batch.Column(keyColumns[1]) : null;
            for (int offset = 0; offset < totalLen; offset += groupIds.Length)
            {
                ct.ThrowIfCancellationRequested();
                int len = Math.Min(groupIds.Length, totalLen - offset);
                bool singleGroup = ResolveGroupIds(k0, k1, offset, len, groupIds, allowFreeze: false, overflow: default, out int singleId, out _, ct);
                if (singleGroup)
                {
                    for (int m = 0; m < states.Length; m++)
                        states[m].AddRangeSingleGroup(batch, singleId, offset, offset + len, ct);
                }
                else
                {
                    var idSpan = groupIds.AsSpan(0, len);
                    for (int m = 0; m < states.Length; m++)
                        states[m].AddBatchMapped(batch, offset, idSpan, ct);
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int AddBatchAdaptive(RecordBatch batch, int start, int len, int[] groupIds, int[] overflow, CancellationToken ct)
        {
            var k0 = (StringArray)batch.Column(keyColumns[0]);
            var k1 = twoKeys ? (StringArray)batch.Column(keyColumns[1]) : null;
            bool singleGroup = ResolveGroupIds(k0, k1, start, len, groupIds, allowFreeze: true, overflow.AsSpan(0, len),
                out int singleId, out int ovfCount, ct);
            if (singleGroup && singleId >= 0)
            {
                for (int m = 0; m < states.Length; m++)
                    states[m].AddRangeSingleGroup(batch, singleId, start, start + len, ct);
                return 0;
            }
            if (ovfCount == len) return len;
            var idSpan = groupIds.AsSpan(0, len);
            for (int m = 0; m < states.Length; m++)
                states[m].AddBatchMapped(batch, start, idSpan, ct);
            return ovfCount;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private bool ResolveGroupIds(StringArray k0, StringArray? k1, int start, int len, int[] groupIds,
            bool allowFreeze, Span<int> overflow, out int singleId, out int ovfCount, CancellationToken ct)
        {
            singleId = -1;
            ovfCount = 0;
            var off0 = k0.ValueOffsets;
            var val0 = k0.ValueBuffer.Span;
            bool hasNull0 = k0.NullCount != 0;
            var bmp0 = hasNull0 ? k0.NullBitmapBuffer.Span : default;
            int arrOff0 = k0.Offset;

            ReadOnlySpan<int> off1 = default;
            ReadOnlySpan<byte> val1 = default;
            ReadOnlySpan<byte> bmp1 = default;
            bool hasNull1 = false;
            int arrOff1 = 0;
            if (k1 is not null)
            {
                off1 = k1.ValueOffsets;
                val1 = k1.ValueBuffer.Span;
                hasNull1 = k1.NullCount != 0;
                bmp1 = hasNull1 ? k1.NullBitmapBuffer.Span : default;
                arrOff1 = k1.Offset;
            }

            bool lastValid = false;
            bool lastNull0 = false, lastNull1 = false;
            int lastS0 = 0, lastL0 = 0, lastS1 = 0, lastL1 = 0;
            int lastId = -1;
            bool allSame = true;

            for (int r = 0; r < len; r++)
            {
                if ((r & 1023) == 0) ct.ThrowIfCancellationRequested();
                int row = start + r;
                bool n0 = hasNull0 && !BitUtility.GetBit(bmp0, arrOff0 + row);
                int s0 = off0[row];
                int l0 = n0 ? 0 : off0[row + 1] - s0;
                bool n1 = false;
                int s1 = 0, l1 = 0;
                if (twoKeys)
                {
                    n1 = hasNull1 && !BitUtility.GetBit(bmp1, arrOff1 + row);
                    s1 = off1[row];
                    l1 = n1 ? 0 : off1[row + 1] - s1;
                }

                int id;
                if (lastValid &&
                    n0 == lastNull0 && (n0 || (l0 == lastL0 && val0.Slice(s0, l0).SequenceEqual(val0.Slice(lastS0, lastL0)))) &&
                    (!twoKeys || (n1 == lastNull1 && (n1 || (l1 == lastL1 && val1.Slice(s1, l1).SequenceEqual(val1.Slice(lastS1, lastL1)))))))
                {
                    id = lastId;
                }
                else
                {
                    ReadOnlySpan<byte> slice0 = n0 ? default : val0.Slice(s0, l0);
                    ReadOnlySpan<byte> slice1 = twoKeys && !n1 ? val1.Slice(s1, l1) : default;
                    id = FindOrAdd(n0, slice0, n1, slice1, allowFreeze);
                    lastValid = true;
                    lastNull0 = n0; lastS0 = s0; lastL0 = l0;
                    lastNull1 = n1; lastS1 = s1; lastL1 = l1;
                    lastId = id;
                    if (r == 0) singleId = id;
                    else if (id != singleId) allSame = false;
                }

                groupIds[r] = id;
                if (id < 0) overflow[ovfCount++] = row;
            }
            return allSame && singleId >= 0;
        }

        internal IEnumerable<RecordBatch> Emit(Schema outputSchema, int batchSize, CancellationToken ct)
        {
            for (int start = 0; start < groupCount; start += batchSize)
            {
                ct.ThrowIfCancellationRequested();
                int count = Math.Min(batchSize, groupCount - start);
                var arrays = new IArrowArray[outputSchema.FieldsList.Count];
                arrays[0] = BuildKeyArray(start, count, second: false, ct);
                if (twoKeys) arrays[1] = BuildKeyArray(start, count, second: true, ct);
                int keyOffset = twoKeys ? 2 : 1;
                for (int m = 0; m < states.Length; m++)
                    arrays[keyOffset + m] = states[m].BuildArray(start, count, ct);
                yield return new RecordBatch(outputSchema, arrays, count);
            }
        }

        private StringArray BuildKeyArray(int start, int count, bool second, CancellationToken ct)
        {
            byte[] offsetsBuf = new byte[(count + 1) * sizeof(int)];
            var offsets = MemoryMarshal.Cast<byte, int>(offsetsBuf.AsSpan());
            int totalBytes = 0, nulls = 0;
            for (int i = 0; i < count; i++)
            {
                if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                ref readonly var e = ref entries[start + i];
                int l = second ? e.Len1 : e.Len0;
                if (l < 0) nulls++;
                else totalBytes = checked(totalBytes + l);
                offsets[i + 1] = totalBytes;
            }
            byte[] dataBuf = new byte[totalBytes];
            byte[]? validity = nulls == 0 ? null : new byte[(count + 7) >> 3];
            for (int i = 0; i < count; i++)
            {
                if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                ref readonly var e = ref entries[start + i];
                int l = second ? e.Len1 : e.Len0;
                if (l < 0) continue;
                if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                if (l > 0)
                {
                    int off = second ? e.Off1 : e.Off0;
                    keyArena.AsSpan(off, l).CopyTo(dataBuf.AsSpan(offsets[i], l));
                }
            }
            return new StringArray(new ArrayData(StringType.Default, count, nulls, 0,
                [validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(offsetsBuf), new ArrowBuffer(dataBuf)]));
        }

        public void Dispose() { }

        private sealed class MetricState
        {
            private readonly Metric metric;
            private readonly IArrowType? inputType;
            private long[] counts;
            private double[]? doubleVals;
            private float[]? floatVals;
            private long[]? longVals;
            private int[]? intVals;

            internal long ProjectedByteSize(int cap) =>
                (long)cap * sizeof(long)
                + (doubleVals is null ? 0L : (long)cap * sizeof(double))
                + (floatVals is null ? 0L : (long)cap * sizeof(float))
                + (longVals is null ? 0L : (long)cap * sizeof(long))
                + (intVals is null ? 0L : (long)cap * sizeof(int));

            internal MetricState(Metric metric, IArrowType? inputType, int capacity)
            {
                this.metric = metric;
                this.inputType = inputType;
                counts = new long[capacity];
                switch (metric.Kind)
                {
                    case AggregateKind.Count:
                        break;
                    case AggregateKind.Sum when metric.Output.DataType is DoubleType:
                    case AggregateKind.Avg:
                        doubleVals = new double[capacity];
                        break;
                    case AggregateKind.Sum:
                        longVals = new long[capacity];
                        break;
                    case AggregateKind.Min:
                    case AggregateKind.Max:
                        if (inputType is DoubleType) doubleVals = new double[capacity];
                        else if (inputType is FloatType) floatVals = new float[capacity];
                        else if (inputType is Int64Type or TimestampType) longVals = new long[capacity];
                        else intVals = new int[capacity];
                        break;
                }
            }

            internal void Grow(int newCap)
            {
                System.Array.Resize(ref counts, newCap);
                if (doubleVals is not null) System.Array.Resize(ref doubleVals, newCap);
                if (floatVals is not null) System.Array.Resize(ref floatVals, newCap);
                if (longVals is not null) System.Array.Resize(ref longVals, newCap);
                if (intVals is not null) System.Array.Resize(ref intVals, newCap);
            }

            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            internal void AddRangeSingleGroup(RecordBatch batch, int g, int start, int end, CancellationToken ct)
            {
                int len = end - start;
                if (metric.Kind == AggregateKind.Count)
                {
                    long present;
                    if (metric.Input < 0)
                    {
                        present = len;
                    }
                    else
                    {
                        var countCol = batch.Column(metric.Input);
                        if (countCol.NullCount == 0) present = len;
                        else if (countCol.NullCount == countCol.Length) present = 0;
                        else if (start == 0 && end == countCol.Length) present = len - countCol.NullCount;
                        else
                        {
                            var cbmp = countCol.Data.Buffers[0].Span;
                            int coff = countCol.Offset;
                            present = 0;
                            for (int i = start; i < end; i++)
                            {
                                if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                if (BitUtility.GetBit(cbmp, coff + i)) present++;
                            }
                        }
                    }
                    counts[g] = checked(counts[g] + present);
                    return;
                }
                var col = batch.Column(metric.Input);
                int nulls = col.NullCount;
                if (nulls == col.Length) return;
                bool hasNulls = nulls != 0;
                var bmp = hasNulls ? col.Data.Buffers[0].Span : default;
                int off = col.Offset;

                switch (metric.Kind)
                {
                    case AggregateKind.Sum when longVals is not null:
                    {
                        if (col is Int64Array l64)
                        {
                            long sum = longVals[g];
                            var vals = l64.Values;
                            if (!hasNulls)
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    sum = checked(sum + vals[i]);
                                }
                                counts[g] = checked(counts[g] + len);
                            }
                            else
                            {
                                long c = 0;
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    if (BitUtility.GetBit(bmp, off + i)) { sum = checked(sum + vals[i]); c++; }
                                }
                                counts[g] = checked(counts[g] + c);
                            }
                            longVals[g] = sum;
                        }
                        else
                        {
                            var i32 = (Int32Array)col;
                            long sum = longVals[g];
                            var vals = i32.Values;
                            if (!hasNulls)
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    sum = checked(sum + vals[i]);
                                }
                                counts[g] = checked(counts[g] + len);
                            }
                            else
                            {
                                long c = 0;
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    if (BitUtility.GetBit(bmp, off + i)) { sum = checked(sum + vals[i]); c++; }
                                }
                                counts[g] = checked(counts[g] + c);
                            }
                            longVals[g] = sum;
                        }
                        break;
                    }
                    case AggregateKind.Sum:
                    case AggregateKind.Avg:
                    {
                        double sum = doubleVals![g];
                        long c = 0;
                        if (col is DoubleArray da)
                        {
                            var vals = da.Values;
                            if (!hasNulls)
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    sum += vals[i];
                                }
                                c = len;
                            }
                            else
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    if (BitUtility.GetBit(bmp, off + i)) { sum += vals[i]; c++; }
                                }
                            }
                        }
                        else if (col is FloatArray fa)
                        {
                            var vals = fa.Values;
                            if (!hasNulls)
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    sum += vals[i];
                                }
                                c = len;
                            }
                            else
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    if (BitUtility.GetBit(bmp, off + i)) { sum += vals[i]; c++; }
                                }
                            }
                        }
                        else if (col is Int64Array l64)
                        {
                            var vals = l64.Values;
                            if (!hasNulls)
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    sum += vals[i];
                                }
                                c = len;
                            }
                            else
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    if (BitUtility.GetBit(bmp, off + i)) { sum += vals[i]; c++; }
                                }
                            }
                        }
                        else
                        {
                            var i32 = (Int32Array)col;
                            var vals = i32.Values;
                            if (!hasNulls)
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    sum += vals[i];
                                }
                                c = len;
                            }
                            else
                            {
                                for (int i = start; i < end; i++)
                                {
                                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                    if (BitUtility.GetBit(bmp, off + i)) { sum += vals[i]; c++; }
                                }
                            }
                        }
                        doubleVals[g] = sum;
                        counts[g] = checked(counts[g] + c);
                        break;
                    }
                    case AggregateKind.Min:
                    case AggregateKind.Max:
                        AddMinMaxSingleGroup(col, g, start, end, hasNulls, bmp, off, metric.Kind == AggregateKind.Min, ct);
                        break;
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            private void AddMinMaxSingleGroup(IArrowArray col, int g, int start, int end,
                bool hasNulls, ReadOnlySpan<byte> bmp, int off, bool isMin, CancellationToken ct)
            {
                bool has = counts[g] != 0;
                if (doubleVals is not null)
                {
                    var vals = ((DoubleArray)col).Values;
                    double ext = doubleVals[g];
                    for (int i = start; i < end; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (hasNulls && !BitUtility.GetBit(bmp, off + i)) continue;
                        double v = vals[i];
                        if (!has) { ext = v; has = true; }
                        else if (isMin ? (v < ext || (double.IsNaN(ext) && !double.IsNaN(v)))
                                       : (v > ext || (double.IsNaN(v) && !double.IsNaN(ext))))
                            ext = v;
                    }
                    if (has) { doubleVals[g] = ext; counts[g] = 1; }
                }
                else if (floatVals is not null)
                {
                    var vals = ((FloatArray)col).Values;
                    float ext = floatVals[g];
                    for (int i = start; i < end; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (hasNulls && !BitUtility.GetBit(bmp, off + i)) continue;
                        float v = vals[i];
                        if (!has) { ext = v; has = true; }
                        else if (isMin ? (v < ext || (float.IsNaN(ext) && !float.IsNaN(v)))
                                       : (v > ext || (float.IsNaN(v) && !float.IsNaN(ext))))
                            ext = v;
                    }
                    if (has) { floatVals[g] = ext; counts[g] = 1; }
                }
                else if (longVals is not null)
                {
                    var vals = col is Int64Array a ? a.Values : ((TimestampArray)col).Values;
                    long ext = longVals[g];
                    for (int i = start; i < end; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (hasNulls && !BitUtility.GetBit(bmp, off + i)) continue;
                        long v = vals[i];
                        if (!has) { ext = v; has = true; }
                        else if (isMin ? v < ext : v > ext) ext = v;
                    }
                    if (has) { longVals[g] = ext; counts[g] = 1; }
                }
                else
                {
                    var vals = col is Int32Array a ? a.Values : ((Date32Array)col).Values;
                    int ext = intVals![g];
                    for (int i = start; i < end; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (hasNulls && !BitUtility.GetBit(bmp, off + i)) continue;
                        int v = vals[i];
                        if (!has) { ext = v; has = true; }
                        else if (isMin ? v < ext : v > ext) ext = v;
                    }
                    if (has) { intVals[g] = ext; counts[g] = 1; }
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            internal void AddBatchMapped(RecordBatch batch, int start, ReadOnlySpan<int> groupIds, CancellationToken ct)
            {
                int len = groupIds.Length;
                if (metric.Kind == AggregateKind.Count)
                {
                    if (metric.Input < 0)
                    {
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g >= 0) counts[g] = checked(counts[g] + 1);
                        }
                        return;
                    }
                    var countCol = batch.Column(metric.Input);
                    if (countCol.NullCount == 0)
                    {
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g >= 0) counts[g] = checked(counts[g] + 1);
                        }
                    }
                    else if (countCol.NullCount < countCol.Length)
                    {
                        var cbmp = countCol.Data.Buffers[0].Span;
                        int coff = countCol.Offset + start;
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g >= 0 && BitUtility.GetBit(cbmp, coff + r)) counts[g] = checked(counts[g] + 1);
                        }
                    }
                    return;
                }

                var col = batch.Column(metric.Input);
                int nulls = col.NullCount;
                if (nulls == col.Length) return;
                bool hasNulls = nulls != 0;
                var bmp = hasNulls ? col.Data.Buffers[0].Span : default;
                int off = col.Offset + start;

                if (metric.Kind == AggregateKind.Sum && longVals is not null)
                {
                    if (col is Int64Array l64)
                    {
                        var vals = l64.Values.Slice(start, len);
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                            longVals[g] = checked(longVals[g] + vals[r]);
                            counts[g] = checked(counts[g] + 1);
                        }
                    }
                    else
                    {
                        var vals = ((Int32Array)col).Values.Slice(start, len);
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                            longVals[g] = checked(longVals[g] + vals[r]);
                            counts[g] = checked(counts[g] + 1);
                        }
                    }
                    return;
                }

                if (metric.Kind is AggregateKind.Sum or AggregateKind.Avg)
                {
                    var d = doubleVals!;
                    if (col is DoubleArray da)
                    {
                        var vals = da.Values.Slice(start, len);
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                            d[g] += vals[r];
                            counts[g] = checked(counts[g] + 1);
                        }
                    }
                    else if (col is FloatArray fa)
                    {
                        var vals = fa.Values.Slice(start, len);
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                            d[g] += vals[r];
                            counts[g] = checked(counts[g] + 1);
                        }
                    }
                    else if (col is Int64Array l64)
                    {
                        var vals = l64.Values.Slice(start, len);
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                            d[g] += vals[r];
                            counts[g] = checked(counts[g] + 1);
                        }
                    }
                    else
                    {
                        var vals = ((Int32Array)col).Values.Slice(start, len);
                        for (int r = 0; r < len; r++)
                        {
                            if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                            int g = groupIds[r];
                            if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                            d[g] += vals[r];
                            counts[g] = checked(counts[g] + 1);
                        }
                    }
                    return;
                }

                bool isMin = metric.Kind == AggregateKind.Min;
                if (doubleVals is not null)
                {
                    var vals = ((DoubleArray)col).Values.Slice(start, len);
                    var ext = doubleVals;
                    for (int r = 0; r < len; r++)
                    {
                        if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                        int g = groupIds[r];
                        if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                        double v = vals[r];
                        if (counts[g] == 0) { ext[g] = v; counts[g] = 1; }
                        else
                        {
                            double cur = ext[g];
                            if (isMin ? (v < cur || (double.IsNaN(cur) && !double.IsNaN(v)))
                                      : (v > cur || (double.IsNaN(v) && !double.IsNaN(cur))))
                                ext[g] = v;
                        }
                    }
                }
                else if (floatVals is not null)
                {
                    var vals = ((FloatArray)col).Values.Slice(start, len);
                    var ext = floatVals;
                    for (int r = 0; r < len; r++)
                    {
                        if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                        int g = groupIds[r];
                        if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                        float v = vals[r];
                        if (counts[g] == 0) { ext[g] = v; counts[g] = 1; }
                        else
                        {
                            float cur = ext[g];
                            if (isMin ? (v < cur || (float.IsNaN(cur) && !float.IsNaN(v)))
                                      : (v > cur || (float.IsNaN(v) && !float.IsNaN(cur))))
                                ext[g] = v;
                        }
                    }
                }
                else if (longVals is not null)
                {
                    var vals = (col is Int64Array a ? a.Values : ((TimestampArray)col).Values).Slice(start, len);
                    var ext = longVals;
                    for (int r = 0; r < len; r++)
                    {
                        if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                        int g = groupIds[r];
                        if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                        long v = vals[r];
                        if (counts[g] == 0) { ext[g] = v; counts[g] = 1; }
                        else if (isMin ? v < ext[g] : v > ext[g]) ext[g] = v;
                    }
                }
                else
                {
                    var vals = (col is Int32Array a ? a.Values : ((Date32Array)col).Values).Slice(start, len);
                    var ext = intVals!;
                    for (int r = 0; r < len; r++)
                    {
                        if ((r & 4095) == 0) ct.ThrowIfCancellationRequested();
                        int g = groupIds[r];
                        if (g < 0 || (hasNulls && !BitUtility.GetBit(bmp, off + r))) continue;
                        int v = vals[r];
                        if (counts[g] == 0) { ext[g] = v; counts[g] = 1; }
                        else if (isMin ? v < ext[g] : v > ext[g]) ext[g] = v;
                    }
                }
            }

            internal IArrowArray BuildArray(int start, int count, CancellationToken ct)
            {
                if (metric.Kind == AggregateKind.Count)
                {
                    var b = new Int64Array.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        b.Append(counts[start + i]);
                    }
                    return b.Build();
                }
                if (metric.Kind == AggregateKind.Avg)
                {
                    var b = new DoubleArray.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        long c = counts[start + i];
                        if (c == 0) b.AppendNull();
                        else b.Append(doubleVals![start + i] / c);
                    }
                    return b.Build();
                }
                if (metric.Kind == AggregateKind.Sum)
                {
                    if (doubleVals is not null)
                    {
                        var b = new DoubleArray.Builder();
                        b.Reserve(count);
                        for (int i = 0; i < count; i++)
                        {
                            if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                            if (counts[start + i] == 0) b.AppendNull();
                            else b.Append(doubleVals[start + i]);
                        }
                        return b.Build();
                    }
                    else
                    {
                        var b = new Int64Array.Builder();
                        b.Reserve(count);
                        for (int i = 0; i < count; i++)
                        {
                            if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                            if (counts[start + i] == 0) b.AppendNull();
                            else b.Append(longVals![start + i]);
                        }
                        return b.Build();
                    }
                }
                // Min / Max
                if (doubleVals is not null)
                {
                    var b = new DoubleArray.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (counts[start + i] == 0) b.AppendNull();
                        else b.Append(doubleVals[start + i]);
                    }
                    return b.Build();
                }
                if (floatVals is not null)
                {
                    var b = new FloatArray.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (counts[start + i] == 0) b.AppendNull();
                        else b.Append(floatVals[start + i]);
                    }
                    return b.Build();
                }
                if (longVals is not null)
                {
                    if (metric.Output.DataType is TimestampType tsType)
                    {
                        byte[] bytes = new byte[count * sizeof(long)];
                        var dst = MemoryMarshal.Cast<byte, long>(bytes.AsSpan());
                        byte[]? validity = null;
                        int nulls = 0;
                        for (int i = 0; i < count; i++)
                        {
                            if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                            if (counts[start + i] == 0) { nulls++; continue; }
                            dst[i] = longVals[start + i];
                        }
                        if (nulls > 0)
                        {
                            validity = new byte[(count + 7) >> 3];
                            for (int i = 0; i < count; i++)
                            {
                                if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                                if (counts[start + i] != 0) validity[i >> 3] |= (byte)(1 << (i & 7));
                            }
                        }
                        return new TimestampArray(tsType, new ArrowBuffer(bytes),
                            validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), count, nulls, 0);
                    }
                    var b = new Int64Array.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (counts[start + i] == 0) b.AppendNull();
                        else b.Append(longVals[start + i]);
                    }
                    return b.Build();
                }
                if (metric.Output.DataType is Date32Type)
                {
                    var b = new ArrowValues.RawDateBuilder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if (counts[start + i] == 0) b.AppendNull();
                        else b.Append(intVals![start + i]);
                    }
                    return b.Build(null);
                }
                var ib = new Int32Array.Builder();
                ib.Reserve(count);
                for (int i = 0; i < count; i++)
                {
                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                    if (counts[start + i] == 0) ib.AppendNull();
                    else ib.Append(intVals![start + i]);
                }
                return ib.Build();
            }
        }
    }
}
