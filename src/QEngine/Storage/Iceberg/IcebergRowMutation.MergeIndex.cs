using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class IcebergRowMutation
{
    private sealed class StructuralKeyComparer : IEqualityComparer<object>
    {
        internal static readonly StructuralKeyComparer Instance = new();

        public new bool Equals(object? x, object? y)
        {
            if (ReferenceEquals(x, y)) return true;
            if (x is null || y is null) return false;
            if (x is byte[] xb && y is byte[] yb) return xb.AsSpan().SequenceEqual(yb);
            return x.Equals(y);
        }

        public int GetHashCode(object obj)
        {
            if (obj is byte[] bytes)
            {
                var h = new HashCode();
                h.AddBytes(bytes);
                return h.ToHashCode();
            }
            return obj.GetHashCode();
        }
    }

    // Single keys stay boxed scalars in general fallback. Composite keys compare typed components directly,
    // including ordinal strings and byte arrays. Neither delimiters nor culture affect equality.
    private sealed class MergeTuple(object?[] values) : IEquatable<MergeTuple>
    {
        internal object?[] Values { get; } = values;
        public bool Equals(MergeTuple? other)
        {
            if (other is null || Values.Length != other.Values.Length) return false;
            for (int i = 0; i < Values.Length; i++)
                if (!StructuralKeyComparer.Instance.Equals(Values[i], other.Values[i])) return false;
            return true;
        }
        public override bool Equals(object? obj) => obj is MergeTuple other && Equals(other);
        public override int GetHashCode()
        {
            var hash = new HashCode();
            foreach (var value in Values)
                hash.Add(value is null ? 0 : StructuralKeyComparer.Instance.GetHashCode(value));
            return hash.ToHashCode();
        }
    }

    internal readonly record struct MergeMatchSlot(int BatchIdx, int RowIdx);

    private sealed class MergeIndex : IDisposable
    {
        private const byte FlagMatchable = 1;
        private const byte FlagMatched = 2;
        private const byte FlagDuplicate = 4;
        private const byte FlagNullKey = 8;

        private enum FastKeyKind { None, StringUtf8, Int64, Int32 }

        private struct HashEntry
        {
            internal int Hash;
            internal int BatchIdx;
            internal int RowIdx;
            internal int Next;
        }

        private readonly Schema schema;
        private readonly int[] keys;
        private readonly EngineOptions options;
        private readonly bool hasMatchedActions;
        private readonly Func<RecordBatch, int, bool?>? sourceOnFilter;
        private readonly FastKeyKind fastKind;
        private readonly MergeBounds bounds;

        private ResourceAccount? sourceMemory;
        private readonly List<RecordBatch> batches = [];
        private readonly List<byte[]> batchFlags = [];
        private Dictionary<(int BatchIdx, int RowIdx), (int BatchIdx, int RowIdx)>? duplicateOf;
        private Dictionary<object, (int BatchIdx, int RowIdx)>? generalByKey;
        private int[]? buckets;
        private HashEntry[]? entries;
        private int entryCount;
        private long totalRows;
        private MergeSpill? spill;
        private bool insertWindow;
        private bool disposed;

        internal MergeIndex(Schema schema, int[] keys, EngineOptions options, bool hasMatchedActions,
            Func<RecordBatch, int, bool?>? sourceOnFilter = null)
        {
            this.schema = schema;
            this.keys = keys;
            this.options = options;
            this.hasMatchedActions = hasMatchedActions;
            this.sourceOnFilter = sourceOnFilter;
            bounds = new(keys.Select(k => schema.GetFieldByIndex(k).DataType).ToArray());
            if (keys.Length == 1)
            {
                fastKind = schema.GetFieldByIndex(keys[0]).DataType switch
                {
                    StringType => FastKeyKind.StringUtf8,
                    Int64Type or TimestampType => FastKeyKind.Int64,
                    Int32Type or Date32Type => FastKeyKind.Int32,
                    _ => FastKeyKind.None
                };
            }
            if (fastKind == FastKeyKind.None)
                generalByKey = new(StructuralKeyComparer.Instance);
        }

        internal bool IsResident => spill is null;
        internal long Bytes => (sourceMemory?.HeldBytes ?? 0) + (spill?.Bytes ?? 0);
        internal bool ProbeOnly => !hasMatchedActions;

        internal void BeginInsertWindow() { insertWindow = true; spill?.BeginInsertWindow(); }
        internal void EndInsertWindow() { insertWindow = false; spill?.EndInsertWindow(); }
        internal void BeginProbeWindow(ResourceAccount memory) => spill?.BeginProbeWindow(memory);
        internal void EndProbeWindow() => spill?.EndProbeWindow();
        internal void ReserveMatch(ResourceAccount memory, long bytes)
        {
            if (spill is null) memory.Reserve(bytes);
            else spill.ReserveProbe(memory, bytes);
        }

        internal void AddBatch(BatchOwner owner, RecordBatch batch, CancellationToken token)
        {
            if (batch.Length == 0) return;
            var memory = sourceMemory ??= QueryResources.Current.MemoryAccount("MERGE source index");
            if (spill is null)
            {
                long batchBytes = new RetainedSize.BatchTracker().Add(batch);
                long tableBytes = EstimateIndexDeltaBytes(batch.Length);
                long needed = checked(batchBytes + tableBytes + batch.Length + 128L);
                bool exceededRows = totalRows + batch.Length > options.MaxStateRows;
                if (exceededRows || needed > options.MaxMemoryBytes / 3 - memory.HeldBytes || !memory.TryReserve(needed))
                {
                    if (options.SpillDirectory is null)
                    {
                        string reason = exceededRows
                            ? $"MERGE source index exceeded maxStateRows ({options.MaxStateRows}) without spillDirectory configured."
                            : "MERGE source index exceeded MaxMemoryBytes / 3 without spillDirectory configured.";
                        throw new StateLimitException(reason);
                    }
                    TransitionToSpill(memory, token);
                }
                else
                {
                    AddBatchResident(owner, batch, token);
                    return;
                }
            }

            // Spilled path: stream rows into MergeSpill
            spill!.BeginInsertWindow();
            try
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    token.ThrowIfCancellationRequested();
                    bool matchable = sourceOnFilter is null || sourceOnFilter(batch, r) == true;
                    using var scratch = QueryResources.Current.MemoryAccount("MERGE spill input");
                    long rowBytes = checked(192 + RetainedSize.Row(batch, r) +
                        (keys.Length == 1 ? 0 : 24 + RetainedSize.ReferenceArray(keys.Length)));
                    scratch.Reserve(rowBytes);
                    var rowValues = new MergeInput(ReadValues(batch, r)) { Matchable = matchable };
                    if (matchable)
                    {
                        if (fastKind == FastKeyKind.StringUtf8)
                        {
                            var col = (StringArray)batch.Column(keys[0]);
                            if (!col.IsNull(r))
                            {
                                bounds.AddUtf8(col.GetBytes(r));
                                memory.Replace(memory.HeldBytes, bounds.RetainedBytes);
                            }
                        }
                        else if (Key(rowValues.Values) is { } key)
                        {
                            bounds.Add(key);
                            memory.Replace(memory.HeldBytes, bounds.RetainedBytes);
                        }
                    }
                    spill.Add(rowValues);
                }
            }
            finally { spill.EndInsertWindow(); }
            totalRows += batch.Length;
        }

        private long EstimateIndexDeltaBytes(int rows)
        {
            if (fastKind != FastKeyKind.None)
            {
                long nextCount = entryCount + rows;
                long curEntries = entries?.Length ?? 0;
                long curBuckets = buckets?.Length ?? 0;
                long nextEntries = curEntries;
                if (nextCount > curEntries)
                {
                    nextEntries = Math.Max(64, curEntries);
                    while (nextEntries < nextCount) nextEntries <<= 1;
                }
                long nextBuckets = curBuckets;
                if (nextCount * 4 > curBuckets * 3)
                {
                    nextBuckets = Math.Max(128, curBuckets);
                    while (nextCount * 4 > nextBuckets * 3) nextBuckets <<= 1;
                }
                return checked((nextEntries - curEntries) * 16L + (nextBuckets - curBuckets) * 4L);
            }
            return checked(rows * (64L + (keys.Length == 1 ? 32L : 24L + RetainedSize.ReferenceArray(keys.Length))));
        }

        private void AddBatchResident(BatchOwner owner, RecordBatch batch, CancellationToken token)
        {
            var owned = owner.Slice(0, batch.Length);
            int batchIdx = batches.Count;
            batches.Add(owned);
            var flags = new byte[owned.Length];
            batchFlags.Add(flags);
            if (fastKind != FastKeyKind.None)
                EnsureFastCapacity(entryCount + owned.Length);

            int keyCol = keys[0];
            for (int r = 0; r < owned.Length; r++)
            {
                if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                bool matchable = sourceOnFilter is null || sourceOnFilter(owned, r) == true;
                if (!matchable) continue;
                flags[r] |= FlagMatchable;

                switch (fastKind)
                {
                    case FastKeyKind.StringUtf8:
                    {
                        var col = (StringArray)owned.Column(keyCol);
                        if (col.IsNull(r)) { flags[r] |= FlagNullKey; continue; }
                        ReadOnlySpan<byte> utf8 = col.GetBytes(r);
                        int hash = HashUtf8(utf8);
                        if (TryInsertFastString(hash, utf8, batchIdx, r, out var prev))
                        {
                            bounds.AddUtf8(utf8);
                        }
                        else
                        {
                            MarkDuplicate(prev, batchIdx, r);
                        }
                        break;
                    }
                    case FastKeyKind.Int64:
                    {
                        var col = owned.Column(keyCol);
                        if (col.IsNull(r)) { flags[r] |= FlagNullKey; continue; }
                        long val = ReadInt64(col, r);
                        int hash = val.GetHashCode();
                        if (TryInsertFastInt64(hash, val, batchIdx, r, out var prev))
                        {
                            bounds.Add(val);
                        }
                        else
                        {
                            MarkDuplicate(prev, batchIdx, r);
                        }
                        break;
                    }
                    case FastKeyKind.Int32:
                    {
                        var col = owned.Column(keyCol);
                        if (col.IsNull(r)) { flags[r] |= FlagNullKey; continue; }
                        int val = ReadInt32(col, r);
                        int hash = val.GetHashCode();
                        if (TryInsertFastInt32(hash, val, batchIdx, r, out var prev))
                        {
                            bounds.Add(val);
                        }
                        else
                        {
                            MarkDuplicate(prev, batchIdx, r);
                        }
                        break;
                    }
                    default:
                    {
                        object? key = ReadKeyObject(owned, r);
                        if (key is null) { flags[r] |= FlagNullKey; continue; }
                        if (generalByKey!.TryAdd(key, (batchIdx, r)))
                        {
                            bounds.Add(key);
                        }
                        else
                        {
                            MarkDuplicate(generalByKey[key], batchIdx, r);
                        }
                        break;
                    }
                }
            }
            totalRows += owned.Length;
        }

        private void MarkDuplicate((int BatchIdx, int RowIdx) first, int batchIdx, int rowIdx)
        {
            batchFlags[first.BatchIdx][first.RowIdx] |= FlagDuplicate;
            duplicateOf ??= [];
            duplicateOf[(batchIdx, rowIdx)] = first;
        }

        private void TransitionToSpill(ResourceAccount memory, CancellationToken token)
        {
            spill = new MergeSpill(options, schema, keys, deferIndex: true, trackMatchesInMemory: true);
            spill.BeginInsertWindow();
            try
            {
                for (int b = 0; b < batches.Count; b++)
                {
                    var batch = batches[b];
                    var flags = batchFlags[b];
                    for (int r = 0; r < batch.Length; r++)
                    {
                        token.ThrowIfCancellationRequested();
                        var input = new MergeInput(ReadValues(batch, r))
                        {
                            Matchable = (flags[r] & FlagMatchable) != 0
                        };
                        spill.Add(input);
                    }
                    batch.Dispose();
                }
            }
            finally
            {
                spill.EndInsertWindow();
            }
            batches.Clear();
            batchFlags.Clear();
            duplicateOf = null;
            generalByKey = null;
            buckets = null;
            entries = null;
            entryCount = 0;
            memory.Release(memory.HeldBytes);
            memory.Reserve(bounds.RetainedBytes);
            if (insertWindow) spill.BeginInsertWindow();
        }

        private void EnsureFastCapacity(int requiredEntries)
        {
            if (entries is null || entries.Length < requiredEntries)
            {
                int newLen = Math.Max(64, entries?.Length ?? 0);
                while (newLen < requiredEntries) newLen <<= 1;
                System.Array.Resize(ref entries, newLen);
            }
            if (buckets is null || requiredEntries * 4 > buckets.Length * 3)
            {
                int newBuckets = Math.Max(128, buckets?.Length ?? 0);
                while (requiredEntries * 4 > newBuckets * 3) newBuckets <<= 1;
                buckets = new int[newBuckets];
                System.Array.Fill(buckets, -1);
                int mask = newBuckets - 1;
                for (int i = 0; i < entryCount; i++)
                {
                    int b = entries[i].Hash & mask;
                    entries[i].Next = buckets[b];
                    buckets[b] = i;
                }
            }
        }

        private bool TryInsertFastString(int hash, ReadOnlySpan<byte> utf8, int batchIdx, int rowIdx, out (int, int) existing)
        {
            var localEntries = entries!;
            int mask = buckets!.Length - 1;
            int bucket = hash & mask;
            int keyCol = keys[0];
            for (int i = buckets[bucket]; i >= 0; i = localEntries[i].Next)
            {
                if (localEntries[i].Hash != hash) continue;
                var prevCol = (StringArray)batches[localEntries[i].BatchIdx].Column(keyCol);
                if (prevCol.GetBytes(localEntries[i].RowIdx).SequenceEqual(utf8))
                {
                    existing = (localEntries[i].BatchIdx, localEntries[i].RowIdx);
                    return false;
                }
            }
            int idx = entryCount++;
            localEntries[idx] = new HashEntry { Hash = hash, BatchIdx = batchIdx, RowIdx = rowIdx, Next = buckets[bucket] };
            buckets[bucket] = idx;
            existing = default;
            return true;
        }

        private bool TryInsertFastInt64(int hash, long val, int batchIdx, int rowIdx, out (int, int) existing)
        {
            var localEntries = entries!;
            int mask = buckets!.Length - 1;
            int bucket = hash & mask;
            int keyCol = keys[0];
            for (int i = buckets[bucket]; i >= 0; i = localEntries[i].Next)
            {
                if (localEntries[i].Hash != hash) continue;
                if (ReadInt64(batches[localEntries[i].BatchIdx].Column(keyCol), localEntries[i].RowIdx) == val)
                {
                    existing = (localEntries[i].BatchIdx, localEntries[i].RowIdx);
                    return false;
                }
            }
            int idx = entryCount++;
            localEntries[idx] = new HashEntry { Hash = hash, BatchIdx = batchIdx, RowIdx = rowIdx, Next = buckets[bucket] };
            buckets[bucket] = idx;
            existing = default;
            return true;
        }

        private bool TryInsertFastInt32(int hash, int val, int batchIdx, int rowIdx, out (int, int) existing)
        {
            var localEntries = entries!;
            int mask = buckets!.Length - 1;
            int bucket = hash & mask;
            int keyCol = keys[0];
            for (int i = buckets[bucket]; i >= 0; i = localEntries[i].Next)
            {
                if (localEntries[i].Hash != hash) continue;
                if (ReadInt32(batches[localEntries[i].BatchIdx].Column(keyCol), localEntries[i].RowIdx) == val)
                {
                    existing = (localEntries[i].BatchIdx, localEntries[i].RowIdx);
                    return false;
                }
            }
            int idx = entryCount++;
            localEntries[idx] = new HashEntry { Hash = hash, BatchIdx = batchIdx, RowIdx = rowIdx, Next = buckets[bucket] };
            buckets[bucket] = idx;
            existing = default;
            return true;
        }

        internal bool TryMatchResident(RecordBatch targetBatch, int[] targetColumns, int row, out MergeMatchSlot slot)
        {
            slot = new(-1, -1);
            if (spill is not null) return false;
            switch (fastKind)
            {
                case FastKeyKind.StringUtf8:
                {
                    if (buckets is null) return false;
                    var localEntries = entries!;
                    var col = (StringArray)targetBatch.Column(targetColumns[0]);
                    if (col.IsNull(row)) return false;
                    ReadOnlySpan<byte> utf8 = col.GetBytes(row);
                    int hash = HashUtf8(utf8);
                    int keyCol = keys[0];
                    for (int i = buckets[hash & (buckets.Length - 1)]; i >= 0; i = localEntries[i].Next)
                    {
                        if (localEntries[i].Hash != hash) continue;
                        var srcCol = (StringArray)batches[localEntries[i].BatchIdx].Column(keyCol);
                        if (srcCol.GetBytes(localEntries[i].RowIdx).SequenceEqual(utf8))
                            return FinalizeResidentMatch(localEntries[i].BatchIdx, localEntries[i].RowIdx, out slot);
                    }
                    return false;
                }
                case FastKeyKind.Int64:
                {
                    if (buckets is null) return false;
                    var localEntries = entries!;
                    var col = targetBatch.Column(targetColumns[0]);
                    if (col.IsNull(row)) return false;
                    long val = ReadInt64(col, row);
                    int hash = val.GetHashCode();
                    int keyCol = keys[0];
                    for (int i = buckets[hash & (buckets.Length - 1)]; i >= 0; i = localEntries[i].Next)
                    {
                        if (localEntries[i].Hash != hash) continue;
                        if (ReadInt64(batches[localEntries[i].BatchIdx].Column(keyCol), localEntries[i].RowIdx) == val)
                            return FinalizeResidentMatch(localEntries[i].BatchIdx, localEntries[i].RowIdx, out slot);
                    }
                    return false;
                }
                case FastKeyKind.Int32:
                {
                    if (buckets is null) return false;
                    var localEntries = entries!;
                    var col = targetBatch.Column(targetColumns[0]);
                    if (col.IsNull(row)) return false;
                    int val = ReadInt32(col, row);
                    int hash = val.GetHashCode();
                    int keyCol = keys[0];
                    for (int i = buckets[hash & (buckets.Length - 1)]; i >= 0; i = localEntries[i].Next)
                    {
                        if (localEntries[i].Hash != hash) continue;
                        if (ReadInt32(batches[localEntries[i].BatchIdx].Column(keyCol), localEntries[i].RowIdx) == val)
                            return FinalizeResidentMatch(localEntries[i].BatchIdx, localEntries[i].RowIdx, out slot);
                    }
                    return false;
                }
                default:
                {
                    object? key = ReadKeyObject(targetBatch, targetColumns, row);
                    if (key is null || !generalByKey!.TryGetValue(key, out var hit)) return false;
                    return FinalizeResidentMatch(hit.BatchIdx, hit.RowIdx, out slot);
                }
            }
        }

        private bool FinalizeResidentMatch(int batchIdx, int rowIdx, out MergeMatchSlot slot)
        {
            ref byte flag = ref batchFlags[batchIdx][rowIdx];
            if ((flag & FlagDuplicate) != 0 && hasMatchedActions)
                throw new InvalidOperationException("Multiple MERGE source rows matched one target row.");
            flag |= FlagMatched;
            slot = new(batchIdx, rowIdx);
            return true;
        }

        internal long EstimateResidentRowBytes(MergeMatchSlot slot) =>
            RetainedSize.Row(batches[slot.BatchIdx], slot.RowIdx);

        internal IArrowArray GatherResidentColumn(int sourceCol, ReadOnlySpan<MergeMatchSlot> slots, CancellationToken token)
        {
            var type = schema.GetFieldByIndex(sourceCol).DataType;
            int count = slots.Length;
            switch (type)
            {
                case Int64Type:
                {
                    var b = new Int64Array.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        var s = slots[i];
                        if (s.BatchIdx < 0) { b.AppendNull(); continue; }
                        var arr = (Int64Array)batches[s.BatchIdx].Column(sourceCol);
                        if (arr.IsNull(s.RowIdx)) b.AppendNull();
                        else b.Append(arr.GetValue(s.RowIdx)!.Value);
                    }
                    return b.Build();
                }
                case Int32Type:
                {
                    var b = new Int32Array.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        var s = slots[i];
                        if (s.BatchIdx < 0) { b.AppendNull(); continue; }
                        var arr = (Int32Array)batches[s.BatchIdx].Column(sourceCol);
                        if (arr.IsNull(s.RowIdx)) b.AppendNull();
                        else b.Append(arr.GetValue(s.RowIdx)!.Value);
                    }
                    return b.Build();
                }
                case DoubleType:
                {
                    var b = new DoubleArray.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        var s = slots[i];
                        if (s.BatchIdx < 0) { b.AppendNull(); continue; }
                        var arr = (DoubleArray)batches[s.BatchIdx].Column(sourceCol);
                        if (arr.IsNull(s.RowIdx)) b.AppendNull();
                        else b.Append(arr.GetValue(s.RowIdx)!.Value);
                    }
                    return b.Build();
                }
                case FloatType:
                {
                    var b = new FloatArray.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        var s = slots[i];
                        if (s.BatchIdx < 0) { b.AppendNull(); continue; }
                        var arr = (FloatArray)batches[s.BatchIdx].Column(sourceCol);
                        if (arr.IsNull(s.RowIdx)) b.AppendNull();
                        else b.Append(arr.GetValue(s.RowIdx)!.Value);
                    }
                    return b.Build();
                }
                case Date32Type:
                {
                    var b = new Int32Array.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        var s = slots[i];
                        if (s.BatchIdx < 0) { b.AppendNull(); continue; }
                        var arr = (Date32Array)batches[s.BatchIdx].Column(sourceCol);
                        if (arr.IsNull(s.RowIdx)) b.AppendNull();
                        else b.Append(arr.Values[s.RowIdx]);
                    }
                    var ints = b.Build();
                    return new Date32Array(new ArrayData(Date32Type.Default, ints.Length, ints.NullCount, ints.Offset, ints.Data.Buffers));
                }
                case BooleanType:
                {
                    var b = new BooleanArray.Builder();
                    b.Reserve(count);
                    for (int i = 0; i < count; i++)
                    {
                        var s = slots[i];
                        if (s.BatchIdx < 0) { b.AppendNull(); continue; }
                        var arr = (BooleanArray)batches[s.BatchIdx].Column(sourceCol);
                        if (arr.IsNull(s.RowIdx)) b.AppendNull();
                        else b.Append(arr.GetValue(s.RowIdx)!.Value);
                    }
                    return b.Build();
                }
                case StringType:
                {
                    var b = new StringArray.Builder();
                    for (int i = 0; i < count; i++)
                    {
                        var s = slots[i];
                        if (s.BatchIdx < 0) { b.AppendNull(); continue; }
                        var arr = (StringArray)batches[s.BatchIdx].Column(sourceCol);
                        if (arr.IsNull(s.RowIdx)) b.AppendNull();
                        else b.Append(arr.GetBytes(s.RowIdx));
                    }
                    return b.Build();
                }
                default:
                {
                    var values = new object?[count];
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        var s = slots[i];
                        values[i] = s.BatchIdx < 0 ? null : MergeValue(batches[s.BatchIdx].Column(sourceCol), s.RowIdx);
                    }
                    return ArrowValues.Build(type, values);
                }
            }
        }

        internal MergeInput? Match(RecordBatch batch, int[] columns, int row, ResourceAccount memory)
        {
            if (spill is null)
            {
                if (!TryMatchResident(batch, columns, row, out var slot)) return null;
                return new MergeInput(ReadValues(batches[slot.BatchIdx], slot.RowIdx)) { Matched = true };
            }
            ReserveMatch(memory, 24 + RetainedSize.ReferenceArray(columns.Length));
            var values = new object?[columns.Length];
            for (int i = 0; i < columns.Length; i++)
            {
                var array = batch.Column(columns[i]);
                ReserveMatch(memory, RetainedSize.Value(array, row));
                if (MergeValue(array, row) is not { } value) return null;
                values[i] = value;
            }
            return spill.Match(values, hasMatchedActions);
        }

        internal IEnumerable<MergeInput> Unmatched(CancellationToken token)
        {
            if (spill is not null) return spill.Unmatched(token);
            return EnumerateResidentUnmatched(token);
        }

        private IEnumerable<MergeInput> EnumerateResidentUnmatched(CancellationToken token)
        {
            for (int b = 0; b < batches.Count; b++)
            {
                var batch = batches[b];
                var flags = batchFlags[b];
                for (int r = 0; r < batch.Length; r++)
                {
                    if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                    byte f = flags[r];
                    if ((f & FlagMatchable) == 0 || (f & FlagNullKey) != 0)
                    {
                        yield return new MergeInput(ReadValues(batch, r)) { Matchable = (f & FlagMatchable) != 0 };
                        continue;
                    }
                    if ((f & FlagMatched) != 0) continue;
                    if (duplicateOf is not null && duplicateOf.TryGetValue((b, r), out var first) &&
                        (batchFlags[first.BatchIdx][first.RowIdx] & FlagMatched) != 0)
                        continue;
                    yield return new MergeInput(ReadValues(batch, r));
                }
            }
        }

        internal IEnumerable<MergeMatchSlot[]> ResidentUnmatchedBatches(int limit, CancellationToken token)
        {
            var chunk = new List<MergeMatchSlot>(Math.Min(limit, 4096));
            for (int b = 0; b < batches.Count; b++)
            {
                var batch = batches[b];
                var flags = batchFlags[b];
                for (int r = 0; r < batch.Length; r++)
                {
                    if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                    byte f = flags[r];
                    if ((f & FlagMatchable) != 0 && (f & FlagNullKey) == 0)
                    {
                        if ((f & FlagMatched) != 0) continue;
                        if (duplicateOf is not null && duplicateOf.TryGetValue((b, r), out var first) &&
                            (batchFlags[first.BatchIdx][first.RowIdx] & FlagMatched) != 0)
                            continue;
                    }
                    chunk.Add(new(b, r));
                    if (chunk.Count >= limit)
                    {
                        yield return chunk.ToArray();
                        chunk.Clear();
                    }
                }
            }
            if (chunk.Count > 0) yield return chunk.ToArray();
        }

        internal JsonElement Candidates(string[] columns) => bounds.Predicate(columns);

        private object? Key(object?[] values)
        {
            if (keys.Length == 1) return values[keys[0]];
            var tuple = new object?[keys.Length];
            for (int i = 0; i < keys.Length; i++)
            {
                if (values[keys[i]] is not { } value) return null;
                tuple[i] = value;
            }
            return new MergeTuple(tuple);
        }

        private object? ReadKeyObject(RecordBatch batch, int row) => ReadKeyObject(batch, keys, row);

        private static object? ReadKeyObject(RecordBatch batch, int[] cols, int row)
        {
            if (cols.Length == 1) return MergeValue(batch.Column(cols[0]), row);
            var tuple = new object?[cols.Length];
            for (int i = 0; i < cols.Length; i++)
            {
                if (MergeValue(batch.Column(cols[i]), row) is not { } value) return null;
                tuple[i] = value;
            }
            return new MergeTuple(tuple);
        }

        private static int HashUtf8(ReadOnlySpan<byte> utf8)
        {
            uint h = 2166136261u;
            foreach (byte b in utf8) h = unchecked((h ^ b) * 16777619u);
            return unchecked((int)h);
        }

        private static long ReadInt64(IArrowArray col, int row) => col switch
        {
            Int64Array i64 => i64.Values[row],
            TimestampArray ts => ts.Values[row],
            _ => (long)ArrowValues.Get(col, row)!
        };

        private static int ReadInt32(IArrowArray col, int row) => col switch
        {
            Int32Array i32 => i32.Values[row],
            Date32Array d32 => d32.Values[row],
            _ => (int)ArrowValues.Get(col, row)!
        };

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            try
            {
                foreach (var batch in batches) batch.Dispose();
                batches.Clear();
            }
            finally
            {
                try { spill?.Dispose(); }
                finally { sourceMemory?.Dispose(); }
            }
        }
    }
}
