using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static bool CanUseCompositeGroupAggregate(Schema schema, int[] keys, Metric[] metrics, EngineOptions options)
    {
        if (!options.CompactStringGroups || !BitConverter.IsLittleEndian) return false;
        if (keys.Length is < 2 or > 16 || metrics.Length == 0) return false;
        // Preserve 2-string key specialization for StringGroupAggregate / CompactStringGroupCache.
        if (keys.Length == 2 && schema[keys[0]].DataType is StringType && schema[keys[1]].DataType is StringType)
            return false;
        foreach (int k in keys)
        {
            if (schema[k].DataType is not (Int32Type or Int64Type or Date32Type or TimestampType or Decimal128Type or StringType))
                return false;
        }
        foreach (var m in metrics)
        {
            if (m.Order >= 0) return false;
            if (m.Kind == AggregateKind.Count) continue;
            if (m.Kind is not (AggregateKind.Sum or AggregateKind.Avg)) return false;
            if (m.DecimalInput is not null && !options.BatchDecimalExpressions) return false;
            var t = schema[m.Input].DataType;
            if (t is not (Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type))
                return false;
        }
        return true;
    }

    private static bool CanUseCompositeCountDistinct(Schema schema, int[] keys, Metric[] metrics, EngineOptions options)
    {
        if (!options.CompactStringGroups || options.SpillDirectory is not null || !BitConverter.IsLittleEndian) return false;
        if (keys.Length is < 1 or > 16 || metrics.Length == 0) return false;
        foreach (int k in keys)
        {
            if (schema[k].DataType is not (Int32Type or Int64Type or Date32Type or TimestampType or Decimal128Type or StringType))
                return false;
        }
        int distinctCol = -1;
        foreach (var m in metrics)
        {
            if (m.Order >= 0) return false;
            if (m.Kind == AggregateKind.CountDistinct)
            {
                if (m.Input < 0 || schema[m.Input].DataType is not (Int32Type or Int64Type)) return false;
                if (distinctCol >= 0 && distinctCol != m.Input) return false;
                distinctCol = m.Input;
                continue;
            }
            if (m.Kind == AggregateKind.Count) continue;
            if (m.Kind is not (AggregateKind.Sum or AggregateKind.Avg)) return false;
            if (m.DecimalInput is not null && !options.BatchDecimalExpressions) return false;
            var t = schema[m.Input].DataType;
            if (t is not (Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type))
                return false;
        }
        return distinctCol >= 0;
    }

    private static Relation CompositeGroupAggregate(Relation input, int[] keys, Metric[] metrics, Schema outputSchema,
        EngineOptions options)
    {
        bool hasDistinct = metrics.Any(m => m.Kind == AggregateKind.CountDistinct);
        return new Relation(outputSchema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount(hasDistinct ? "Count distinct aggregate" : "Hash aggregate");
            CompositeGroupTable? table = null;
            try
            {
                foreach (var batch in input.Read(ct))
                {
                    using (batch)
                    {
                        ct.ThrowIfCancellationRequested();
                        if (batch.Length == 0) continue;
                        table ??= new CompositeGroupTable(input.Schema, keys, metrics, options, memory);
                        table.AddBatch(batch, ct);
                    }
                }
                if (table is not null)
                {
                    foreach (var outBatch in table.Emit(outputSchema, options.BatchSize, ct))
                        yield return outBatch;
                }
            }
            finally
            {
                table?.Dispose();
            }
        }
    }

    private sealed class CompositeGroupTable : IDisposable
    {
        private enum KeyKind : byte { Int32, Int64, Decimal128, String }

        private struct StringSlice
        {
            internal int Offset;
            internal int Length;
        }

        private readonly int[] keyColumns;
        private readonly KeyKind[] keyKinds;
        private readonly IArrowType[] keyTypes;
        private readonly Metric[] metrics;
        private readonly EngineOptions options;
        private readonly ResourceAccount memory;
        private readonly int distinctColumn;
        private readonly string stateOpName;

        // Per-key typed group storage (one active array per key column).
        private readonly int[]?[] int32Keys;
        private readonly long[]?[] int64Keys;
        private readonly Int128[]?[] decKeys;
        private readonly StringSlice[]?[] strKeys;
        private readonly bool hasStrings;

        private byte[] stringArena;
        private int arenaUsed;
        private int[] buckets;
        private uint[] hashes;
        private ushort[] nullMasks;
        private int capacity;
        private int groupCount;
        private long reservedBytes;
        private readonly CompositeMetricState[] states;

        // Flat unmanaged open-addressing hash set for integer COUNT(DISTINCT):
        // stores distinct (groupId, int64 value) pairs with zero object boxing.
        private long[]? distinctGroupCounts;
        private int[] distinctBuckets;
        private int[] distinctGroups;
        private long[] distinctValues;
        private int distinctCapacity;
        private int distinctCount;

        internal CompositeGroupTable(Schema schema, int[] keys, Metric[] metrics, EngineOptions options,
            ResourceAccount memory)
        {
            keyColumns = keys;
            this.metrics = metrics;
            this.options = options;
            this.memory = memory;
            distinctColumn = -1;
            for (int m = 0; m < metrics.Length; m++)
                if (metrics[m].Kind == AggregateKind.CountDistinct) { distinctColumn = metrics[m].Input; break; }
            stateOpName = distinctColumn >= 0 ? "Count distinct aggregate" : "Hash aggregate";

            keyKinds = new KeyKind[keys.Length];
            keyTypes = new IArrowType[keys.Length];
            int32Keys = new int[]?[keys.Length];
            int64Keys = new long[]?[keys.Length];
            decKeys = new Int128[]?[keys.Length];
            strKeys = new StringSlice[]?[keys.Length];

            int initialCap = Math.Clamp(options.MaxStateRows, 1, 64);
            int initialBuckets = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(4, initialCap * 2));
            bool anyStrings = false;
            for (int k = 0; k < keys.Length; k++)
            {
                var t = schema[keys[k]].DataType;
                keyTypes[k] = t;
                keyKinds[k] = t switch
                {
                    Int32Type or Date32Type => KeyKind.Int32,
                    Int64Type or TimestampType => KeyKind.Int64,
                    Decimal128Type => KeyKind.Decimal128,
                    StringType => KeyKind.String,
                    _ => throw new NotSupportedException($"Unsupported composite key type '{t.Name}'.")
                };
                if (keyKinds[k] == KeyKind.String) anyStrings = true;
            }
            hasStrings = anyStrings;
            int initialArena = hasStrings ? Math.Min(2048, Math.Max(64, initialCap * 32)) : 0;

            states = new CompositeMetricState[metrics.Length];
            for (int m = 0; m < metrics.Length; m++)
                states[m] = new CompositeMetricState(metrics[m],
                    metrics[m].Input >= 0 ? schema[metrics[m].Input].DataType : null);

            int initDistCap = distinctColumn >= 0 ? Math.Clamp(options.MaxStateRows, 1, 64) : 0;
            int initDistBuckets = distinctColumn >= 0 ? (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(4, initDistCap * 2)) : 0;

            // Scale initial capacity down under tight memory budgets so small inputs retain parity with the general hash table.
            while (initialCap > 1 &&
                EstimateBytes(initialBuckets, initialCap, initialArena, initDistBuckets, initDistCap) > memory.AvailableBytes)
            {
                initialCap = Math.Max(1, initialCap / 2);
                initialBuckets = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(4, initialCap * 2));
                if (hasStrings) initialArena = Math.Max(64, initialCap * 16);
                if (distinctColumn >= 0)
                {
                    initDistCap = Math.Max(1, initDistCap / 2);
                    initDistBuckets = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(4, initDistCap * 2));
                }
            }

            ReserveDelta(EstimateBytes(initialBuckets, initialCap, initialArena, initDistBuckets, initDistCap));
            capacity = initialCap;
            buckets = new int[initialBuckets];
            buckets.AsSpan().Fill(-1);
            hashes = new uint[initialCap];
            nullMasks = new ushort[initialCap];
            stringArena = hasStrings ? new byte[initialArena] : [];

            for (int k = 0; k < keys.Length; k++)
            {
                switch (keyKinds[k])
                {
                    case KeyKind.Int32: int32Keys[k] = new int[initialCap]; break;
                    case KeyKind.Int64: int64Keys[k] = new long[initialCap]; break;
                    case KeyKind.Decimal128: decKeys[k] = new Int128[initialCap]; break;
                    case KeyKind.String: strKeys[k] = new StringSlice[initialCap]; break;
                }
            }
            for (int m = 0; m < metrics.Length; m++)
                states[m].Allocate(initialCap);

            if (distinctColumn >= 0)
            {
                distinctGroupCounts = new long[initialCap];
                distinctCapacity = initDistCap;
                distinctBuckets = new int[initDistBuckets];
                distinctBuckets.AsSpan().Fill(-1);
                distinctGroups = new int[initDistCap];
                distinctValues = new long[initDistCap];
            }
            else
            {
                distinctBuckets = [];
                distinctGroups = [];
                distinctValues = [];
            }
        }

        private long EstimateBytes(int bucketCap, int entryCap, long arenaCap, int distBucketCap, int distEntryCap)
        {
            long total = 256L + (long)bucketCap * sizeof(int) + (long)entryCap * (sizeof(uint) + sizeof(ushort)) + arenaCap;
            for (int k = 0; k < keyKinds.Length; k++)
            {
                total += (long)entryCap * keyKinds[k] switch
                {
                    KeyKind.Int32 => sizeof(int),
                    KeyKind.Int64 => sizeof(long),
                    KeyKind.Decimal128 => 16,
                    _ => Unsafe.SizeOf<StringSlice>()
                };
            }
            for (int m = 0; m < states.Length; m++)
                total += states[m].ProjectedBytes(entryCap);
            if (distinctColumn >= 0)
            {
                total += (long)entryCap * sizeof(long)
                    + (long)distBucketCap * sizeof(int)
                    + (long)distEntryCap * (sizeof(int) + sizeof(long));
            }
            return total;
        }

        private void ReserveDelta(long target)
        {
            long delta = target - reservedBytes;
            if (delta <= 0) return;
            memory.Reserve(delta);
            reservedBytes = target;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ulong Mix(ulong h, ulong v)
        {
            h ^= v;
            h *= 1099511628211UL;
            return h;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ulong HashBytes(ulong h, ReadOnlySpan<byte> bytes)
        {
            h = Mix(h, (ulong)bytes.Length);
            int i = 0;
            if (bytes.Length >= 8)
            {
                ref byte b0 = ref MemoryMarshal.GetReference(bytes);
                for (; i <= bytes.Length - 8; i += 8)
                    h = (h ^ Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref b0, i))) * 1099511628211UL;
            }
            for (; i < bytes.Length; i++)
                h = (h ^ bytes[i]) * 1099511628211UL;
            return h;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint FinalizeHash(ulong h)
        {
            h ^= h >> 33;
            h *= 0xff51afd7ed558ccdUL;
            h ^= h >> 33;
            return (uint)h;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint HashDistinct(int groupId, long val)
        {
            ulong h = unchecked((ulong)(uint)groupId * 0x9E3779B97F4A7C15UL) ^ unchecked((ulong)val * 0xBF58476D1CE4E5B9UL);
            h ^= h >> 33;
            h *= 0xff51afd7ed558ccdUL;
            h ^= h >> 33;
            return (uint)h;
        }

        private void Grow(long requiredArena, bool growEntries, bool growBuckets)
        {
            const int MaxBuckets = 1 << 30;
            if (requiredArena > System.Array.MaxLength)
                throw new StateLimitException("Hash aggregate string key arena exceeded maximum array capacity.");
            long newArenaCap = stringArena.Length;
            if (hasStrings && newArenaCap < requiredArena)
            {
                if (newArenaCap == 0) newArenaCap = 64;
                while (newArenaCap < requiredArena)
                {
                    long doubled = newArenaCap * 2;
                    newArenaCap = doubled > System.Array.MaxLength ? System.Array.MaxLength : doubled;
                }
            }

            int newCap = capacity;
            if (growEntries)
            {
                long doubled = (long)capacity * 2;
                long capped = Math.Min(options.MaxStateRows, System.Array.MaxLength);
                newCap = (int)Math.Min(doubled, capped);
                if (newCap <= groupCount)
                    throw new StateLimitException("Hash aggregate exceeded maximum group entry capacity.");
            }

            int newBuckets = buckets.Length;
            if (growBuckets)
            {
                long doubled = (long)buckets.Length * 2;
                if (doubled > MaxBuckets)
                    throw new StateLimitException("Hash aggregate bucket table exceeded maximum array capacity.");
                newBuckets = (int)doubled;
            }

            ReserveDelta(EstimateBytes(newBuckets, newCap, newArenaCap, distinctBuckets.Length, distinctCapacity));

            if (hasStrings && newArenaCap != stringArena.Length)
                System.Array.Resize(ref stringArena, (int)newArenaCap);

            if (growEntries)
            {
                System.Array.Resize(ref hashes, newCap);
                System.Array.Resize(ref nullMasks, newCap);
                for (int k = 0; k < keyKinds.Length; k++)
                {
                    switch (keyKinds[k])
                    {
                        case KeyKind.Int32: System.Array.Resize(ref int32Keys[k]!, newCap); break;
                        case KeyKind.Int64: System.Array.Resize(ref int64Keys[k]!, newCap); break;
                        case KeyKind.Decimal128: System.Array.Resize(ref decKeys[k]!, newCap); break;
                        case KeyKind.String: System.Array.Resize(ref strKeys[k]!, newCap); break;
                    }
                }
                for (int m = 0; m < states.Length; m++)
                    states[m].Resize(newCap);
                if (distinctGroupCounts is not null)
                    System.Array.Resize(ref distinctGroupCounts, newCap);
                capacity = newCap;
            }

            if (growBuckets)
            {
                var next = new int[newBuckets];
                next.AsSpan().Fill(-1);
                int mask = newBuckets - 1;
                for (int i = 0; i < groupCount; i++)
                {
                    int s = (int)(hashes[i] & (uint)mask);
                    while (next[s] >= 0) s = (s + 1) & mask;
                    next[s] = i;
                }
                buckets = next;
            }
        }

        private void GrowDistinct(bool growEntries, bool growBuckets)
        {
            const int MaxBuckets = 1 << 30;
            int newCap = distinctCapacity;
            if (growEntries)
            {
                long doubled = (long)distinctCapacity * 2;
                long capped = Math.Min(options.MaxStateRows, System.Array.MaxLength);
                newCap = (int)Math.Min(doubled, capped);
                if (newCap <= distinctCount)
                    throw new StateLimitException("Count distinct aggregate exceeded maximum distinct entry capacity.");
            }
            int newBuckets = distinctBuckets.Length;
            if (growBuckets)
            {
                long doubled = (long)distinctBuckets.Length * 2;
                if (doubled > MaxBuckets)
                    throw new StateLimitException("Count distinct aggregate bucket table exceeded maximum array capacity.");
                newBuckets = (int)doubled;
            }

            ReserveDelta(EstimateBytes(buckets.Length, capacity, stringArena.Length, newBuckets, newCap));

            if (growEntries)
            {
                System.Array.Resize(ref distinctGroups, newCap);
                System.Array.Resize(ref distinctValues, newCap);
                distinctCapacity = newCap;
            }
            if (growBuckets)
            {
                var next = new int[newBuckets];
                next.AsSpan().Fill(-1);
                int mask = newBuckets - 1;
                for (int i = 0; i < distinctCount; i++)
                {
                    int s = (int)(HashDistinct(distinctGroups[i], distinctValues[i]) & (uint)mask);
                    while (next[s] >= 0) s = (s + 1) & mask;
                    next[s] = i;
                }
                distinctBuckets = next;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void AddDistinctValue(int groupId, long val)
        {
            int mask = distinctBuckets.Length - 1;
            int slot = (int)(HashDistinct(groupId, val) & (uint)mask);
            while (true)
            {
                int idx = distinctBuckets[slot];
                if (idx < 0) break;
                if (distinctGroups[idx] == groupId && distinctValues[idx] == val) return;
                slot = (slot + 1) & mask;
            }
            GuardState(stateOpName, (long)groupCount + distinctCount + 1L, options);
            bool needEntries = distinctCount >= distinctCapacity;
            bool needBuckets = (distinctCount + 1L) * 10L >= (long)distinctBuckets.Length * 7L;
            if (needEntries || needBuckets)
            {
                GrowDistinct(needEntries, needBuckets);
                mask = distinctBuckets.Length - 1;
                slot = (int)(HashDistinct(groupId, val) & (uint)mask);
                while (distinctBuckets[slot] >= 0) slot = (slot + 1) & mask;
            }
            int entry = distinctCount++;
            distinctGroups[entry] = groupId;
            distinctValues[entry] = val;
            distinctBuckets[slot] = entry;
            distinctGroupCounts![groupId]++;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal void AddBatch(RecordBatch batch, CancellationToken ct)
        {
            int len = batch.Length;
            int kCount = keyColumns.Length;
            var cols = new IArrowArray[kCount];
            var colNulls = new bool[kCount];
            var colInt32 = new Int32Array?[kCount];
            var colDate32 = new Date32Array?[kCount];
            var colInt64 = new Int64Array?[kCount];
            var colTs = new TimestampArray?[kCount];
            var colDec = new Decimal128Array?[kCount];
            var colStr = new StringArray?[kCount];
            for (int k = 0; k < kCount; k++)
            {
                var c = batch.Column(keyColumns[k]);
                cols[k] = c;
                colNulls[k] = c.NullCount != 0;
                switch (keyKinds[k])
                {
                    case KeyKind.Int32:
                        colInt32[k] = c as Int32Array;
                        colDate32[k] = c as Date32Array;
                        break;
                    case KeyKind.Int64:
                        colInt64[k] = c as Int64Array;
                        colTs[k] = c as TimestampArray;
                        break;
                    case KeyKind.Decimal128:
                        colDec[k] = (Decimal128Array)c;
                        break;
                    case KeyKind.String:
                        colStr[k] = (StringArray)c;
                        break;
                }
            }

            // Prepare metric input accessors once per batch.
            var mArrays = new IArrowArray?[metrics.Length];
            bool anyNonDistinctMetrics = false;
            for (int m = 0; m < metrics.Length; m++)
            {
                if (metrics[m].Kind != AggregateKind.CountDistinct)
                {
                    anyNonDistinctMetrics = true;
                    mArrays[m] = metrics[m].Input >= 0 ? batch.Column(metrics[m].Input) : null;
                }
            }

            IArrowArray? distCol = distinctColumn >= 0 ? batch.Column(distinctColumn) : null;
            var dist32 = distCol as Int32Array;
            var dist64 = distCol as Int64Array;
            bool distNullable = distCol is not null && distCol.NullCount != 0;

            Span<int> rowInt32 = stackalloc int[kCount];
            Span<long> rowInt64 = stackalloc long[kCount];
            Span<Int128> rowDec = stackalloc Int128[kCount];
            Span<int> rowStrStart = stackalloc int[kCount];
            Span<int> rowStrLen = stackalloc int[kCount];

            // Cache last resolved row's group ID so adjacent repeated rows
            // (common in sorted/join-clustered streams like Q10) skip hashing completely.
            int lastId = -1;
            ushort lastNullMask = 0;

            for (int row = 0; row < len; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();

                bool sameAsLast = lastId >= 0;
                if (sameAsLast)
                {
                    for (int k = 0; k < kCount; k++)
                    {
                        bool isNull = colNulls[k] && cols[k].IsNull(row);
                        bool lastNull = ((lastNullMask >> k) & 1) != 0;
                        if (isNull != lastNull) { sameAsLast = false; break; }
                        if (isNull) continue;
                        switch (keyKinds[k])
                        {
                            case KeyKind.Int32:
                            {
                                int v = colInt32[k] is { } i32 ? i32.Values[row] : colDate32[k]!.Values[row];
                                if (v != rowInt32[k]) sameAsLast = false;
                                break;
                            }
                            case KeyKind.Int64:
                            {
                                long v = colInt64[k] is { } i64 ? i64.Values[row] : colTs[k]!.Values[row];
                                if (v != rowInt64[k]) sameAsLast = false;
                                break;
                            }
                            case KeyKind.Decimal128:
                            {
                                var da = colDec[k]!;
                                Int128 v = MemoryMarshal.Read<Int128>(da.Data.Buffers[1].Span.Slice((da.Offset + row) * 16, 16));
                                if (v != rowDec[k]) sameAsLast = false;
                                break;
                            }
                            case KeyKind.String:
                            {
                                var sa = colStr[k]!;
                                var offs = sa.ValueOffsets;
                                int s = offs[row];
                                int sl = offs[row + 1] - s;
                                if (sl != rowStrLen[k] ||
                                    !sa.ValueBuffer.Span.Slice(s, sl).SequenceEqual(sa.ValueBuffer.Span.Slice(rowStrStart[k], sl)))
                                    sameAsLast = false;
                                break;
                            }
                        }
                        if (!sameAsLast) break;
                    }
                }

                int id;
                if (sameAsLast)
                {
                    id = lastId;
                }
                else
                {
                    ushort mask = 0;
                    ulong h = 14695981039346656037UL;
                    long addStringBytes = 0;
                    for (int k = 0; k < kCount; k++)
                    {
                        bool isNull = colNulls[k] && cols[k].IsNull(row);
                        if (isNull)
                        {
                            mask |= (ushort)(1 << k);
                            h = Mix(h, 0x9E3779B97F4A7C15UL ^ (ulong)k);
                            continue;
                        }
                        switch (keyKinds[k])
                        {
                            case KeyKind.Int32:
                            {
                                int v = colInt32[k] is { } i32 ? i32.Values[row] : colDate32[k]!.Values[row];
                                rowInt32[k] = v;
                                h = Mix(h, unchecked((ulong)(uint)v));
                                break;
                            }
                            case KeyKind.Int64:
                            {
                                long v = colInt64[k] is { } i64 ? i64.Values[row] : colTs[k]!.Values[row];
                                rowInt64[k] = v;
                                h = Mix(h, unchecked((ulong)v));
                                break;
                            }
                            case KeyKind.Decimal128:
                            {
                                var da = colDec[k]!;
                                Int128 v = MemoryMarshal.Read<Int128>(da.Data.Buffers[1].Span.Slice((da.Offset + row) * 16, 16));
                                rowDec[k] = v;
                                h = Mix(h, unchecked((ulong)v));
                                h = Mix(h, unchecked((ulong)(v >> 64)));
                                break;
                            }
                            case KeyKind.String:
                            {
                                var sa = colStr[k]!;
                                var offs = sa.ValueOffsets;
                                int s = offs[row];
                                int sl = offs[row + 1] - s;
                                var span = sa.ValueBuffer.Span.Slice(s, sl);
                                rowStrStart[k] = s;
                                rowStrLen[k] = sl;
                                addStringBytes += sl;
                                h = HashBytes(h, span);
                                break;
                            }
                        }
                    }

                    uint hash = FinalizeHash(h);
                    id = FindOrInsert(hash, mask, colStr, rowInt32, rowInt64, rowDec, rowStrStart, rowStrLen, addStringBytes);
                    lastId = id;
                    lastNullMask = mask;
                }

                if (distCol is not null && (!distNullable || distCol.IsValid(row)))
                {
                    long dv = dist32 is not null ? dist32.Values[row] : dist64!.Values[row];
                    AddDistinctValue(id, dv);
                }
                if (anyNonDistinctMetrics)
                {
                    for (int m = 0; m < states.Length; m++)
                        if (metrics[m].Kind != AggregateKind.CountDistinct)
                            states[m].AddRow(id, mArrays[m], row);
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int FindOrInsert(uint hash, ushort mask, StringArray?[] colStr,
            ReadOnlySpan<int> rowInt32, ReadOnlySpan<long> rowInt64, ReadOnlySpan<Int128> rowDec,
            ReadOnlySpan<int> rowStrStart, ReadOnlySpan<int> rowStrLen, long addStringBytes)
        {
            int bMask = buckets.Length - 1;
            int slot = (int)(hash & (uint)bMask);
            int kCount = keyKinds.Length;
            while (true)
            {
                int idx = buckets[slot];
                if (idx < 0) break;
                if (hashes[idx] == hash && nullMasks[idx] == mask &&
                    RowEquals(idx, mask, colStr, rowInt32, rowInt64, rowDec, rowStrStart, rowStrLen))
                    return idx;
                slot = (slot + 1) & bMask;
            }

            GuardState(stateOpName, (long)groupCount + distinctCount + 1L, options);
            long reqArena = (long)arenaUsed + addStringBytes;
            bool needArena = hasStrings && reqArena > stringArena.Length;
            bool needEntries = groupCount >= capacity;
            bool needBuckets = (groupCount + 1L) * 10L >= (long)buckets.Length * 7L;
            if (needArena || needEntries || needBuckets)
            {
                Grow(reqArena, needEntries, needBuckets);
                bMask = buckets.Length - 1;
                slot = (int)(hash & (uint)bMask);
                while (buckets[slot] >= 0) slot = (slot + 1) & bMask;
            }

            int id = groupCount++;
            hashes[id] = hash;
            nullMasks[id] = mask;
            for (int k = 0; k < kCount; k++)
            {
                if (((mask >> k) & 1) != 0) continue;
                switch (keyKinds[k])
                {
                    case KeyKind.Int32: int32Keys[k]![id] = rowInt32[k]; break;
                    case KeyKind.Int64: int64Keys[k]![id] = rowInt64[k]; break;
                    case KeyKind.Decimal128: decKeys[k]![id] = rowDec[k]; break;
                    case KeyKind.String:
                    {
                        int sl = rowStrLen[k];
                        int off = arenaUsed;
                        if (sl > 0)
                        {
                            colStr[k]!.ValueBuffer.Span.Slice(rowStrStart[k], sl)
                                .CopyTo(stringArena.AsSpan(off, sl));
                            arenaUsed += sl;
                        }
                        strKeys[k]![id] = new StringSlice { Offset = off, Length = sl };
                        break;
                    }
                }
            }
            buckets[slot] = id;
            return id;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool RowEquals(int idx, ushort mask, StringArray?[] colStr,
            ReadOnlySpan<int> rowInt32, ReadOnlySpan<long> rowInt64, ReadOnlySpan<Int128> rowDec,
            ReadOnlySpan<int> rowStrStart, ReadOnlySpan<int> rowStrLen)
        {
            for (int k = 0; k < keyKinds.Length; k++)
            {
                if (((mask >> k) & 1) != 0) continue;
                switch (keyKinds[k])
                {
                    case KeyKind.Int32:
                        if (int32Keys[k]![idx] != rowInt32[k]) return false;
                        break;
                    case KeyKind.Int64:
                        if (int64Keys[k]![idx] != rowInt64[k]) return false;
                        break;
                    case KeyKind.Decimal128:
                        if (decKeys[k]![idx] != rowDec[k]) return false;
                        break;
                    case KeyKind.String:
                    {
                        var slice = strKeys[k]![idx];
                        if (slice.Length != rowStrLen[k]) return false;
                        if (slice.Length > 0)
                        {
                            var src = colStr[k]!.ValueBuffer.Span.Slice(rowStrStart[k], slice.Length);
                            if (!stringArena.AsSpan(slice.Offset, slice.Length).SequenceEqual(src)) return false;
                        }
                        break;
                    }
                }
            }
            return true;
        }

        internal IEnumerable<RecordBatch> Emit(Schema outputSchema, int batchSize, CancellationToken ct)
        {
            int kCount = keyKinds.Length;
            for (int start = 0; start < groupCount; start += batchSize)
            {
                ct.ThrowIfCancellationRequested();
                int count = Math.Min(batchSize, groupCount - start);
                var arrays = new IArrowArray[outputSchema.FieldsList.Count];
                for (int k = 0; k < kCount; k++)
                    arrays[k] = BuildKeyArray(k, start, count, ct);
                for (int m = 0; m < states.Length; m++)
                {
                    if (metrics[m].Kind == AggregateKind.CountDistinct)
                    {
                        byte[] data = new byte[checked(count * sizeof(long))];
                        distinctGroupCounts!.AsSpan(start, count).CopyTo(MemoryMarshal.Cast<byte, long>(data.AsSpan()));
                        arrays[kCount + m] = new Int64Array(new ArrowBuffer(data), ArrowBuffer.Empty, count, 0, 0);
                    }
                    else
                    {
                        arrays[kCount + m] = states[m].BuildArray(start, count, ct);
                    }
                }
                yield return new RecordBatch(outputSchema, arrays, count);
            }
        }

        private IArrowArray BuildKeyArray(int k, int start, int count, CancellationToken ct)
        {
            ushort bit = (ushort)(1 << k);
            int nulls = 0;
            for (int i = 0; i < count; i++)
                if ((nullMasks[start + i] & bit) != 0) nulls++;

            byte[]? validity = nulls == 0 ? null : new byte[(count + 7) >> 3];
            if (validity is not null)
            {
                for (int i = 0; i < count; i++)
                    if ((nullMasks[start + i] & bit) == 0) validity[i >> 3] |= (byte)(1 << (i & 7));
            }
            var validityBuf = validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity);

            switch (keyKinds[k])
            {
                case KeyKind.Int32:
                {
                    byte[] data = new byte[checked(count * sizeof(int))];
                    int32Keys[k]!.AsSpan(start, count).CopyTo(MemoryMarshal.Cast<byte, int>(data.AsSpan()));
                    return keyTypes[k] is Date32Type
                        ? new Date32Array(new ArrowBuffer(data), validityBuf, count, nulls, 0)
                        : new Int32Array(new ArrowBuffer(data), validityBuf, count, nulls, 0);
                }
                case KeyKind.Int64:
                {
                    byte[] data = new byte[checked(count * sizeof(long))];
                    int64Keys[k]!.AsSpan(start, count).CopyTo(MemoryMarshal.Cast<byte, long>(data.AsSpan()));
                    return keyTypes[k] is TimestampType ts
                        ? new TimestampArray(ts, new ArrowBuffer(data), validityBuf, count, nulls, 0)
                        : new Int64Array(new ArrowBuffer(data), validityBuf, count, nulls, 0);
                }
                case KeyKind.Decimal128:
                {
                    byte[] data = new byte[checked(count * 16)];
                    decKeys[k]!.AsSpan(start, count).CopyTo(MemoryMarshal.Cast<byte, Int128>(data.AsSpan()));
                    return new Decimal128Array(new ArrayData(keyTypes[k], count, nulls, 0,
                        [validityBuf, new ArrowBuffer(data)]));
                }
                default: // String
                {
                    var slices = strKeys[k]!;
                    byte[] offsetsBuf = new byte[checked((count + 1) * sizeof(int))];
                    var offsets = MemoryMarshal.Cast<byte, int>(offsetsBuf.AsSpan());
                    int totalBytes = 0;
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if ((nullMasks[start + i] & bit) == 0)
                            totalBytes = checked(totalBytes + slices[start + i].Length);
                        offsets[i + 1] = totalBytes;
                    }
                    byte[] dataBuf = new byte[totalBytes];
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                        if ((nullMasks[start + i] & bit) != 0) continue;
                        var sl = slices[start + i];
                        if (sl.Length > 0)
                            stringArena.AsSpan(sl.Offset, sl.Length).CopyTo(dataBuf.AsSpan(offsets[i], sl.Length));
                    }
                    return new StringArray(new ArrayData(StringType.Default, count, nulls, 0,
                        [validityBuf, new ArrowBuffer(offsetsBuf), new ArrowBuffer(dataBuf)]));
                }
            }
        }

        public void Dispose() { }

        private sealed class CompositeMetricState(Metric metric, IArrowType? inputType)
        {
            private long[] counts = [];
            private long[]? intSums;
            private double[]? dblSums;
            private DecimalReduction.Total[]? decSums;

            private bool IsDistinct => metric.Kind == AggregateKind.CountDistinct;
            private bool IsDecimal => metric.DecimalInput is not null && metric.Kind is AggregateKind.Sum or AggregateKind.Avg;
            private bool IsIntSum => metric.Kind == AggregateKind.Sum && metric.Output.DataType is Int64Type;
            private bool IsDouble => metric.Kind is AggregateKind.Sum or AggregateKind.Avg && metric.Output.DataType is DoubleType;

            internal long ProjectedBytes(int cap) =>
                IsDistinct ? 0L :
                (long)cap * sizeof(long)
                + (IsDecimal ? (long)cap * Unsafe.SizeOf<DecimalReduction.Total>() : 0L)
                + (IsIntSum ? (long)cap * sizeof(long) : 0L)
                + (IsDouble ? (long)cap * sizeof(double) : 0L);

            internal void Allocate(int cap)
            {
                if (IsDistinct) return;
                counts = new long[cap];
                if (IsDecimal) decSums = new DecimalReduction.Total[cap];
                else if (IsIntSum) intSums = new long[cap];
                else if (IsDouble) dblSums = new double[cap];
            }

            internal void Resize(int newCap)
            {
                if (IsDistinct) return;
                System.Array.Resize(ref counts, newCap);
                if (decSums is not null) System.Array.Resize(ref decSums, newCap);
                if (intSums is not null) System.Array.Resize(ref intSums, newCap);
                if (dblSums is not null) System.Array.Resize(ref dblSums, newCap);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void AddRow(int id, IArrowArray? col, int row)
            {
                if (metric.Kind == AggregateKind.Count)
                {
                    if (col is null || col.NullCount == 0 || col.IsValid(row))
                        counts[id] = checked(counts[id] + 1);
                    return;
                }
                if (col!.NullCount != 0 && col.IsNull(row)) return;
                counts[id] = checked(counts[id] + 1);
                if (decSums is not null)
                {
                    var da = (Decimal128Array)col;
                    Int128 coeff = MemoryMarshal.Read<Int128>(da.Data.Buffers[1].Span.Slice((da.Offset + row) * 16, 16));
                    decSums[id].Add(coeff);
                }
                else if (intSums is not null)
                {
                    long v = col is Int64Array i64 ? i64.Values[row] : ((Int32Array)col).Values[row];
                    intSums[id] = checked(intSums[id] + v);
                }
                else
                {
                    double v = inputType switch
                    {
                        DoubleType => ((DoubleArray)col).Values[row],
                        FloatType => ((FloatArray)col).Values[row],
                        Int64Type => ((Int64Array)col).Values[row],
                        _ => ((Int32Array)col).Values[row]
                    };
                    dblSums![id] += v;
                }
            }

            internal IArrowArray BuildArray(int start, int count, CancellationToken ct)
            {
                if (metric.Kind == AggregateKind.Count)
                {
                    byte[] data = new byte[checked(count * sizeof(long))];
                    counts.AsSpan(start, count).CopyTo(MemoryMarshal.Cast<byte, long>(data.AsSpan()));
                    return new Int64Array(new ArrowBuffer(data), ArrowBuffer.Empty, count, 0, 0);
                }

                int nulls = 0;
                for (int i = 0; i < count; i++)
                    if (counts[start + i] == 0) nulls++;
                byte[]? validity = nulls == 0 ? null : new byte[(count + 7) >> 3];
                if (validity is not null)
                {
                    for (int i = 0; i < count; i++)
                        if (counts[start + i] != 0) validity[i >> 3] |= (byte)(1 << (i & 7));
                }
                var validityBuf = validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity);

                if (decSums is not null)
                {
                    var target = (Decimal128Type)metric.Output.DataType;
                    var inType = metric.DecimalInput!;
                    byte[] data = new byte[checked(count * 16)];
                    var dst = MemoryMarshal.Cast<byte, Int128>(data.AsSpan());
                    Int128 sumLimit = DecimalMath.PowerOfTen(target.Precision);
                    Int128 avgSumLimit = DecimalMath.PowerOfTen(Math.Min(38, inType.Precision + 10));
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        long c = counts[start + i];
                        if (c == 0) continue;
                        var total = decSums[start + i];
                        if (metric.Kind == AggregateKind.Sum)
                        {
                            dst[i] = total.IsInt128 && total.Low > -sumLimit && total.Low < sumLimit
                                ? total.Low
                                : total.FinishSum(inType, target);
                        }
                        else
                        {
                            dst[i] = total.IsInt128 && total.Low > -avgSumLimit && total.Low < avgSumLimit
                                ? DecimalMath.FinishInt128(total.Low, inType.Scale, target, c)
                                : DecimalMath.FinishAverage(total.ToBigInteger(), inType, target, c);
                        }
                    }
                    return new Decimal128Array(new ArrayData(target, count, nulls, 0, [validityBuf, new ArrowBuffer(data)]));
                }

                if (intSums is not null)
                {
                    byte[] data = new byte[checked(count * sizeof(long))];
                    intSums.AsSpan(start, count).CopyTo(MemoryMarshal.Cast<byte, long>(data.AsSpan()));
                    return new Int64Array(new ArrowBuffer(data), validityBuf, count, nulls, 0);
                }

                byte[] dData = new byte[checked(count * sizeof(double))];
                var dstDbl = MemoryMarshal.Cast<byte, double>(dData.AsSpan());
                if (metric.Kind == AggregateKind.Sum)
                    dblSums!.AsSpan(start, count).CopyTo(dstDbl);
                else
                {
                    for (int i = 0; i < count; i++)
                    {
                        long c = counts[start + i];
                        if (c != 0) dstDbl[i] = dblSums![start + i] / c;
                    }
                }
                return new DoubleArray(new ArrowBuffer(dData), validityBuf, count, nulls, 0);
            }
        }
    }
}
