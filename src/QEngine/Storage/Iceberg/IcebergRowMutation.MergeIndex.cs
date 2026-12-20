using System.Text.Json;
using Apache.Arrow;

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

    // Single keys stay boxed scalars. Composite keys compare typed components directly,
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

    private sealed class MergeIndex(Schema schema, int[] keys, EngineOptions options, bool hasMatchedActions,
        Func<RecordBatch, int, bool?>? sourceOnFilter = null) : IDisposable
    {
        private ResourceAccount? sourceMemory;
        private Dictionary<object, MergeInput> byKey = new(StructuralKeyComparer.Instance);
        private List<MergeInput> ordered = [];
        private MergeSpill? spill;
        private bool insertWindow;
        internal void BeginInsertWindow() { insertWindow = true; spill?.BeginInsertWindow(); }
        internal void EndInsertWindow() { insertWindow = false; spill?.EndInsertWindow(); }
        private readonly MergeBounds bounds = new(keys.Select(k => schema.GetFieldByIndex(k).DataType).ToArray());
        internal long Bytes => (sourceMemory?.HeldBytes ?? 0) + (spill?.Bytes ?? 0);
        internal bool ProbeOnly => !hasMatchedActions;

        internal void BeginProbeWindow(ResourceAccount memory) => spill?.BeginProbeWindow(memory);
        internal void EndProbeWindow() => spill?.EndProbeWindow();
        internal void ReserveMatch(ResourceAccount memory, long bytes)
        {
            if (spill is null) memory.Reserve(bytes);
            else spill.ReserveProbe(memory, bytes);
        }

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

        internal void Add(RecordBatch batch, int row, CancellationToken token)
        {
            bool matchable = sourceOnFilter is null || sourceOnFilter(batch, row) == true;
            var memory = sourceMemory ??= QueryResources.Current.MemoryAccount("MERGE source index");
            long bytes = checked(192 + RetainedSize.Row(batch, row) +
                (keys.Length == 1 ? 0 : 24 + RetainedSize.ReferenceArray(keys.Length)));
            bool exceededRows = ordered.Count >= options.MaxStateRows;
            if (spill is null && (exceededRows ||
                bytes > options.MaxMemoryBytes / 3 - memory.HeldBytes || !memory.TryReserve(bytes)))
            {
                if (options.SpillDirectory is null)
                {
                    string reason = exceededRows
                        ? $"MERGE source index exceeded maxStateRows ({options.MaxStateRows}) without spillDirectory configured."
                        : "MERGE source index exceeded MaxMemoryBytes / 3 without spillDirectory configured.";
                    throw new StateLimitException(reason);
                }
                spill = new MergeSpill(options, schema, keys);
                foreach (var entry in ordered)
                {
                    token.ThrowIfCancellationRequested();
                    spill.Add(entry);
                }
                byKey = new(StructuralKeyComparer.Instance);
                ordered = [];
                memory.Release(memory.HeldBytes);
                memory.Reserve(bounds.RetainedBytes);
                if (insertWindow) spill.BeginInsertWindow();
            }

            if (spill is not null)
            {
                using var scratch = QueryResources.Current.MemoryAccount("MERGE spill input");
                scratch.Reserve(bytes);
                var rowValues = new MergeInput(ReadValues(batch, row)) { Matchable = matchable };
                if (matchable && Key(rowValues.Values) is { } key)
                {
                    bounds.Add(key);
                    memory.Replace(memory.HeldBytes, bounds.RetainedBytes);
                }
                spill.Add(rowValues);
                return;
            }

            var item = new MergeInput(ReadValues(batch, row)) { Matchable = matchable };
            ordered.Add(item);
            if (!matchable || Key(item.Values) is not { } value) return;
            if (byKey.TryAdd(value, item)) bounds.Add(value);
            else byKey[value].Duplicate = true;
        }

        internal MergeInput? Match(RecordBatch batch, int[] columns, int row, ResourceAccount memory)
        {
            if (columns.Length == 1 && spill is null)
                return Probe(Read(columns[0]));
            ReserveMatch(memory, 24 + RetainedSize.ReferenceArray(columns.Length));
            var values = new object?[columns.Length];
            for (int i = 0; i < columns.Length; i++)
            {
                if (Read(columns[i]) is not { } value) return null;
                values[i] = value;
            }
            return spill is null ? Probe(new MergeTuple(values)) : spill.Match(values, hasMatchedActions);

            object? Read(int column)
            {
                var array = batch.Column(column);
                ReserveMatch(memory, RetainedSize.Value(array, row));
                return MergeValue(array, row);
            }
        }

        private MergeInput? Probe(object? key)
        {
            if (key is null || !byKey.TryGetValue(key, out var item)) return null;
            if (item.Duplicate && hasMatchedActions)
                throw new InvalidOperationException("Multiple MERGE source rows matched one target row.");
            item.Matched = true;
            return item;
        }

        internal IEnumerable<MergeInput> Unmatched(CancellationToken token)
        {
            if (spill is not null) return spill.Unmatched(token);
            return ordered.Where(row =>
            {
                token.ThrowIfCancellationRequested();
                return !row.Matchable || Key(row.Values) is not { } key || !byKey[key].Matched;
            });
        }

        internal JsonElement Candidates(string[] columns) => bounds.Predicate(columns);

        public void Dispose()
        {
            try { spill?.Dispose(); }
            finally { sourceMemory?.Dispose(); }
        }
    }
}
