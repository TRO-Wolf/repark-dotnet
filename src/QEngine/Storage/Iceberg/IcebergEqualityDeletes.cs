using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;

namespace QEngine;

// Equality files can be shared by many data files. Read each once, then bind
// its key tuple to the physical ordinals of each eligible data file by field ID.
internal sealed class EqualityDeletePlan
{
    private sealed record Key(int Id, string Name);
    private sealed record Source(Key[] Keys, List<IcebergParquetFile> Targets);
    private readonly Dictionary<IcebergFileIdentity, Source> sources = [];
    internal bool HasDeletes => sources.Count != 0;

    internal void Register(IcebergParquetFile file, JsonElement attributes, IReadOnlyDictionary<string, string> paths)
    {
        if (!attributes.TryGetProperty("equalityDeletes", out var references)) return;
        foreach (var reference in references.EnumerateArray())
        {
            var name = reference.GetProperty("name").GetString();
            if (name is null || !paths.TryGetValue(name, out var path))
                throw new ArgumentException("Unknown Iceberg equality delete source.");
            var identity = IcebergFileIdentity.Parse(path, reference);
            var keys = reference.GetProperty("keys").EnumerateArray().Select(k =>
                (k.GetProperty("id").GetInt32(), k.GetProperty("name").GetString()
                    ?? throw new ArgumentException("Missing equality field name."))).ToArray();
            Add(file, identity, keys);
        }
    }

    internal void Add(IcebergParquetFile file, IcebergFileIdentity identity, IEnumerable<(int Id, string Name)> fields)
    {
        var keys = fields.Select(k => new Key(k.Id, k.Name)).ToArray();
        if (keys.Length == 0 || keys.Any(k => k.Id <= 0) || keys.Select(k => k.Id).Distinct().Count() != keys.Length)
            throw new ArgumentException("Invalid Iceberg equality key IDs.");
        if (!sources.TryGetValue(identity, out var source))
            sources.Add(identity, source = new(keys, []));
        if (!keys.SequenceEqual(source.Keys)) throw new InvalidDataException("Conflicting Iceberg equality key definitions.");
        source.Targets.Add(file);
    }

    internal sealed record LoadedEqualityGroup(HashSet<object?[]> Keys, int[] FieldIds, IArrowType[] KeyTypes);

    private sealed record TaskSource(Key[] Keys, List<QEngine.Iceberg.IcebergScanTask> Targets);
    private readonly Dictionary<IcebergFileIdentity, TaskSource> taskSources = [];
    internal bool HasTaskDeletes => taskSources.Count != 0;

    internal void AddForTask(QEngine.Iceberg.IcebergScanTask task, IcebergFileIdentity identity, IEnumerable<(int Id, string Name)> fields)
    {
        var keys = fields.Select(k => new Key(k.Id, k.Name)).ToArray();
        if (keys.Length == 0 || keys.Any(k => k.Id <= 0) || keys.Select(k => k.Id).Distinct().Count() != keys.Length)
            throw new ArgumentException("Invalid Iceberg equality key IDs.");
        if (!taskSources.TryGetValue(identity, out var source))
            taskSources.Add(identity, source = new(keys, []));
        if (!keys.SequenceEqual(source.Keys)) throw new InvalidDataException("Conflicting Iceberg equality key definitions.");
        source.Targets.Add(task);
    }

    internal Dictionary<QEngine.Iceberg.IcebergScanTask, List<LoadedEqualityGroup>> LoadForTasks(
        int batchSize, ResourceAccount memory, ref int remainingRows, CancellationToken token,
        IReadOnlyDictionary<IcebergFileIdentity, Func<Stream>>? streamFactories = null)
    {
        var result = new Dictionary<QEngine.Iceberg.IcebergScanTask, List<LoadedEqualityGroup>>();
        using var options = ArrowReaderProperties.GetDefault();
        options.PreBuffer = false;
        options.BatchSize = batchSize;
        foreach (var (identity, source) in taskSources)
        {
            token.ThrowIfCancellationRequested();
            using var reader = streamFactories is not null && streamFactories.TryGetValue(identity, out var factory)
                ? new FileReader(factory(), arrowProperties: options)
                : new FileReader(identity.Path, arrowProperties: options);
            identity.Validate(reader);
            var physical = source.Keys.Select(k => IcebergParquetFile.PhysicalColumn(reader, k.Name, k.Id)).ToArray();
            var types = source.Keys.Select(k => reader.Schema.GetFieldByName(k.Name).DataType).ToArray();
            if (types.Any(type => ArrowValues.IsNested(type)))
                throw new NotSupportedException("Struct/list/map equality delete keys are not supported.");
            var keys = new HashSet<object?[]>(KeyComparer.Instance);
            memory.Reserve(256);
            using var batches = reader.GetRecordBatchReader(Enumerable.Range(0, reader.NumRowGroups).ToArray(), physical);
            long records = 0;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                using var batch = batches.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult();
                if (batch is null) break;
                for (int i = 0; i < batch.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    var key = EqualityMatch.Read(batch, i, null);
                    if (keys.Contains(key)) continue;
                    if (remainingRows-- == 0) throw new StateLimitException("Iceberg deletes exceeded maxStateRows.");
                    memory.Reserve(128L + key.Length * 40L + KeyByteOverhead(key));
                    keys.Add(key);
                }
                records = checked(records + batch.Length);
            }
            if (records != identity.Rows)
                throw new InvalidDataException("Iceberg equality delete record count differs from the manifest.");
            var group = new LoadedEqualityGroup(keys, source.Keys.Select(k => k.Id).ToArray(), types);
            foreach (var task in source.Targets)
            {
                if (!result.TryGetValue(task, out var list)) result.Add(task, list = []);
                list.Add(group);
            }
        }
        return result;
    }

    internal void Load(Dictionary<IcebergParquetFile, IcebergRowDeletes> index, int batchSize, ResourceAccount memory,
        ref int remainingRows, CancellationToken token)
    {
        using var options = ArrowReaderProperties.GetDefault();
        options.PreBuffer = false;
        options.BatchSize = batchSize;
        foreach (var (identity, source) in sources)
        {
            token.ThrowIfCancellationRequested();
            using var reader = new FileReader(identity.Path, arrowProperties: options);
            identity.Validate(reader);
            var physical = source.Keys.Select(k => IcebergParquetFile.PhysicalColumn(reader, k.Name, k.Id)).ToArray();
            var types = source.Keys.Select(k => reader.Schema.GetFieldByName(k.Name).DataType).ToArray();
            if (types.Any(type => ArrowValues.IsNested(type)))
                throw new NotSupportedException("Struct/list/map equality delete keys are not supported.");
            var keys = new HashSet<object?[]>(KeyComparer.Instance);
            memory.Reserve(256);
            foreach (var target in source.Targets)
            {
                int[] ordinals = source.Keys.Select((k, i) => target.KeyOrdinal(k.Id, types[i])).ToArray();
                if (!index.TryGetValue(target, out var bitmap)) index.Add(target, bitmap = new());
                memory.Reserve(256L + ordinals.Length * 4L);
                bitmap.Equalities.Add(new(keys, ordinals));
            }
            using var batches = reader.GetRecordBatchReader(Enumerable.Range(0, reader.NumRowGroups).ToArray(), physical);
            long records = 0;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                using var batch = batches.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult();
                if (batch is null) break;
                for (int i = 0; i < batch.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    var key = EqualityMatch.Read(batch, i, null);
                    if (keys.Contains(key)) continue;
                    if (remainingRows-- == 0) throw new StateLimitException("Iceberg deletes exceeded maxStateRows.");
                    memory.Reserve(128L + key.Length * 40L + KeyByteOverhead(key));
                    keys.Add(key);
                }
                records = checked(records + batch.Length);
            }
            if (records != identity.Rows)
                throw new InvalidDataException("Iceberg equality delete record count differs from the manifest.");
        }
    }

    private static long KeyByteOverhead(object?[] key)
    {
        long bytes = 0;
        foreach (var item in key)
            bytes += item switch
            {
                string s => 24L + s.Length * 2L,
                byte[] b => 24L + b.Length,
                _ => 0L
            };
        return bytes;
    }

    private sealed class KeyComparer : IEqualityComparer<object?[]>
    {
        internal static readonly KeyComparer Instance = new();
        public bool Equals(object?[]? x, object?[]? y)
        {
            if (ReferenceEquals(x, y)) return true;
            if (x is null || y is null || x.Length != y.Length) return false;
            for (int i = 0; i < x.Length; i++)
            {
                if (x[i] is byte[] bx && y[i] is byte[] by)
                {
                    if (!bx.AsSpan().SequenceEqual(by)) return false;
                }
                else if (!object.Equals(x[i], y[i]))
                {
                    return false;
                }
            }
            return true;
        }
        public int GetHashCode(object?[] key)
        {
            var hash = new HashCode();
            foreach (var item in key)
            {
                if (item is byte[] bytes) hash.AddBytes(bytes);
                else hash.Add(item);
            }
            return hash.ToHashCode();
        }
    }
}

internal sealed record EqualityMatch(HashSet<object?[]> Keys, int[] Ordinals)
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    internal bool Matches(RecordBatch batch, int row) => Keys.Contains(Read(batch, row, Ordinals));

    internal static object?[] Read(RecordBatch batch, int row, int[]? ordinals)
    {
        var tuple = new object?[ordinals?.Length ?? batch.ColumnCount];
        for (int i = 0; i < tuple.Length; i++)
        {
            var column = batch.Column(ordinals?[i] ?? i);
            if (column.IsNull(row)) continue;
            tuple[i] = column switch
            {
                // Canonicalize int->long and float->double so legal Iceberg promotions match across
                // delete and data files. All NaNs are equal in Iceberg, while -0.0 and +0.0 differ.
                Int32Array i32 when i32.GetValue(row) is int v => (long)v,
                FloatArray f when f.GetValue(row) is float single =>
                    BitConverter.DoubleToInt64Bits(float.IsNaN(single) ? double.NaN : (double)single),
                DoubleArray d when d.GetValue(row) is double value =>
                    BitConverter.DoubleToInt64Bits(double.IsNaN(value) ? double.NaN : value),
                LargeStringArray large => StrictUtf8.GetString(large.GetBytes(row)),
                StringArray text => StrictUtf8.GetString(text.GetBytes(row)),
                _ => ArrowValues.Get(column, row)
            };
        }
        return tuple;
    }
}
