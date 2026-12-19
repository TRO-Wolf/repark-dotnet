using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergMerge
{
    private sealed class MutableCounts
    {
        internal long Inserted, Updated, Deleted, Unchanged;
    }

    private static Relation Ordered(Relation input, IReadOnlyList<string> keys,
        Func<RecordBatch, int, bool?>? scope, bool validateSourceScope)
    {
        var columns = keys.Select(key => input.Schema.GetFieldIndex(key, StringComparer.Ordinal)).ToArray();
        return new(input.Schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            object?[]? previous = null;
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                for (var row = 0; row < batch.Length; row++)
                {
                    token.ThrowIfCancellationRequested();
                    var key = columns.Select(column => Value(batch.Column(column), row)).ToArray();
                    if (key.Any(value => value is null || value is float single && float.IsNaN(single) || value is double number && double.IsNaN(number)))
                        throw new ArgumentException("Iceberg merge keys must be non-null and ordered; NaN keys are not supported.");
                    if (previous is not null && CompareKey(key, previous) <= 0)
                        throw new ArgumentException("Duplicate or unordered Iceberg merge key.");
                    if (validateSourceScope && scope is not null && scope(batch, row) != true)
                        throw new ArgumentException("Source row is outside the declared merge scope.");
                    previous = key;
                }
                yield return owner.Slice(0, batch.Length);
            }
        }
    }

    private static Relation Changes(Relation target, Relation source, IReadOnlyList<string> keys, IReadOnlyList<string> stamps,
        bool hasScope, Func<RecordBatch, int, bool?>? scope, MutableCounts counts, IcebergMergeOptions options,
        bool preserveLineage = false)
    {
        var keyColumns = keys.Select(key => target.Schema.GetFieldIndex(key, StringComparer.Ordinal)).ToArray();
        var ignore = keys.Concat(stamps).ToHashSet(StringComparer.Ordinal);
        int rowIdCol = preserveLineage ? target.Schema.GetFieldIndex("_row_id", StringComparer.Ordinal) : -1;
        int lastSeqCol = preserveLineage ? target.Schema.GetFieldIndex("_last_updated_sequence_number", StringComparer.Ordinal) : -1;
        var compareColumns = target.Schema.FieldsList.Select((field, index) => (field.Name, index))
            .Where(field => field.index != rowIdCol && field.index != lastSeqCol && !ignore.Contains(field.Name))
            .Select(field => field.index).ToArray();
        var outputSchema = preserveLineage
            ? new Schema(target.Schema.FieldsList.Select((f, idx) => idx == rowIdCol || idx == lastSeqCol
                ? new Field(f.Name, f.DataType, nullable: true, f.Metadata) : f), null)
            : target.Schema;
        return new(outputSchema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var old = new RowCursor(target, keyColumns, scope, token);
            using var incoming = new RowCursor(source, keyColumns, scope, token);
            var hasOld = old.MoveNext();
            var hasNew = incoming.MoveNext();
            var buffer = new List<object?[]>();
            long bufferBytes = 0, totalRows = 0;
            var bufferLimit = Math.Max(1, Math.Min(8L << 20, options.MaxMemoryBytes / 8));
            while (hasOld || hasNew)
            {
                token.ThrowIfCancellationRequested();
                if (hasNew && hasScope && !incoming.InScope) throw new ArgumentException("Source row is outside the declared merge scope.");
                object?[]? output;
                var order = !hasOld ? 1 : !hasNew ? -1 : CompareKey(old.Key, incoming.Key);
                if (order < 0)
                {
                    if (hasScope && old.InScope) { counts.Deleted++; output = null; }
                    else { counts.Unchanged++; output = old.Values; }
                    hasOld = old.MoveNext();
                }
                else if (order > 0)
                {
                    counts.Inserted++;
                    output = preserveLineage ? WithLineage(incoming.Values, null, null) : incoming.Values;
                    hasNew = incoming.MoveNext();
                }
                else
                {
                    if (hasScope && !old.InScope) throw new ArgumentException("Source key would update a row outside the declared merge scope.");
                    var changed = compareColumns.Any(column => !SameValue(old.Values[column], incoming.Values[column]));
                    if (changed)
                    {
                        counts.Updated++;
                        output = preserveLineage ? WithLineage(incoming.Values, old.Values[rowIdCol], null) : incoming.Values;
                    }
                    else { counts.Unchanged++; output = old.Values; }
                    hasOld = old.MoveNext();
                    hasNew = incoming.MoveNext();
                }
                if (output is null) continue;
                var size = RetainedSize.Row(output);
                if (size > bufferLimit) throw new InvalidDataException("Merge row exceeds its output buffer limit.");
                if (++totalRows > options.MaxRows) throw new InvalidDataException("Merge output exceeds the row limit.");
                if (buffer.Count > 0 && (buffer.Count >= options.BatchRows || size > bufferLimit - bufferBytes))
                {
                    yield return Build(buffer);
                    buffer.Clear(); bufferBytes = 0;
                }
                buffer.Add(output);
                bufferBytes += size;
            }
            if (buffer.Count > 0) yield return Build(buffer);
        }
        object?[] WithLineage(object?[] userValues, object? rowId, object? seq)
        {
            var extended = new object?[outputSchema.FieldsList.Count];
            int u = 0;
            for (int c = 0; c < extended.Length; c++)
            {
                if (c == rowIdCol) extended[c] = rowId;
                else if (c == lastSeqCol) extended[c] = seq;
                else extended[c] = userValues[u++];
            }
            return extended;
        }
        RecordBatch Build(IReadOnlyList<object?[]> rows) => BatchViews.Build(outputSchema, rows.Count,
            column => ArrowValues.Build(outputSchema.GetFieldByIndex(column).DataType, rows.Select(row => row[column])));
    }

    private static bool SameValue(object? left, object? right) => (left, right) switch
    {
        (byte[] a, byte[] b) => a.AsSpan().SequenceEqual(b),
        _ => Equals(left, right)
    };

    private static int CompareKey(IReadOnlyList<object?> left, IReadOnlyList<object?> right)
    {
        for (var index = 0; index < left.Count; index++)
        {
            var comparison = ArrowValues.Compare(left[index]!, right[index]!);
            if (comparison != 0) return comparison;
        }
        return 0;
    }

    private static object? Value(IArrowArray array, int row) => array.IsNull(row) ? null : array is StringArray text
        ? IcebergSingleValue.Decode("string", text.GetBytes(row)) : ArrowValues.Get(array, row);

    private sealed class RowCursor : IDisposable
    {
        private readonly IEnumerator<RecordBatch> _reader;
        private readonly int[] _keys;
        private readonly Func<RecordBatch, int, bool?>? _scope;
        private readonly CancellationToken _token;
        private RecordBatch? _batch;
        private int _row;
        internal object?[] Values { get; private set; } = [];
        internal object?[] Key { get; private set; } = [];
        internal bool InScope { get; private set; }

        internal RowCursor(Relation relation, int[] keys, Func<RecordBatch, int, bool?>? scope, CancellationToken token) =>
            (_reader, _keys, _scope, _token) = (relation.Read(token).GetEnumerator(), keys, scope, token);

        internal bool MoveNext()
        {
            _token.ThrowIfCancellationRequested();
            while (_batch is null || _row >= _batch.Length)
            {
                _batch?.Dispose(); _batch = null;
                if (!_reader.MoveNext()) return false;
                _batch = _reader.Current; _row = 0;
            }
            Values = Enumerable.Range(0, _batch.ColumnCount).Select(column => Value(_batch.Column(column), _row)).ToArray();
            Key = _keys.Select(column => Values[column]).ToArray();
            InScope = _scope?.Invoke(_batch, _row) == true;
            _row++;
            return true;
        }
        public void Dispose()
        {
            try { _batch?.Dispose(); } finally { _reader.Dispose(); }
        }
    }
}
