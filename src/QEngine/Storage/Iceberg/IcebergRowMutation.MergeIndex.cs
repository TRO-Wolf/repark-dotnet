using System.Text.Json;
using Apache.Arrow;

namespace QEngine;

public static partial class IcebergRowMutation
{
    // Single keys stay boxed scalars. Composite keys compare typed components directly,
    // including ordinal strings. Neither delimiters nor culture affect equality.
    private sealed class MergeTuple(object?[] values) : IEquatable<MergeTuple>
    {
        internal object?[] Values { get; } = values;
        public bool Equals(MergeTuple? other) => other is not null && Values.AsSpan().SequenceEqual(other.Values);
        public override bool Equals(object? obj) => obj is MergeTuple other && Equals(other);
        public override int GetHashCode()
        {
            var hash = new HashCode();
            foreach (var value in Values) hash.Add(value);
            return hash.ToHashCode();
        }
    }

    private sealed class MergeIndex(Schema schema, int[] keys, EngineOptions options, bool hasMatchedActions) : IDisposable
    {
        private ResourceAccount? sourceMemory;
        private Dictionary<object, MergeInput> byKey = [];
        private List<MergeInput> ordered = [];
        private MergeSpill? spill;
        private bool insertWindow;
        internal void BeginInsertWindow() { insertWindow = true; spill?.BeginInsertWindow(); }
        internal void EndInsertWindow() { insertWindow = false; spill?.EndInsertWindow(); }
        private readonly MergeBounds bounds = new(keys.Length);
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
            var memory = sourceMemory ??= QueryResources.Current.MemoryAccount("MERGE source index");
            long bytes = checked(192 + RetainedSize.Row(batch, row) +
                (keys.Length == 1 ? 0 : 24 + RetainedSize.ReferenceArray(keys.Length)));
            if (spill is null && (ordered.Count >= options.MaxStateRows ||
                bytes > options.MaxMemoryBytes / 3 - memory.HeldBytes || !memory.TryReserve(bytes)))
            {
                if (options.SpillDirectory is null)
                    throw new StateLimitException("MERGE source index exceeded MaxMemoryBytes / 3.");
                spill = new MergeSpill(options, schema, keys);
                foreach (var entry in ordered)
                {
                    token.ThrowIfCancellationRequested();
                    spill.Add(entry);
                }
                byKey = [];
                ordered = [];
                memory.Release(memory.HeldBytes);
                memory.Reserve(bounds.RetainedBytes);
                if (insertWindow) spill.BeginInsertWindow();
            }

            if (spill is not null)
            {
                using var scratch = QueryResources.Current.MemoryAccount("MERGE spill input");
                scratch.Reserve(bytes);
                var rowValues = new MergeInput(ReadValues(batch, row));
                if (Key(rowValues.Values) is { } key)
                {
                    bounds.Add(key);
                    memory.Replace(memory.HeldBytes, bounds.RetainedBytes);
                }
                spill.Add(rowValues);
                return;
            }

            var item = new MergeInput(ReadValues(batch, row));
            ordered.Add(item);
            if (Key(item.Values) is not { } value) return;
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
                return Key(row.Values) is not { } key || !byKey[key].Matched;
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
