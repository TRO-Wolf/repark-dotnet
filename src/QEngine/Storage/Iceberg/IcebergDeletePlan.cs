using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

internal sealed class IcebergDeletePlan
{
    private readonly Dictionary<IcebergFileIdentity, Dictionary<string, List<IcebergParquetFile>>> deletes = [];
    private readonly List<(IcebergParquetFile Target, IcebergDataFile Vector)> deletionVectors = [];
    private readonly Dictionary<IcebergFileIdentity, Dictionary<string, List<IcebergScanTask>>> taskDeletes = [];
    private readonly List<(IcebergScanTask Target, IcebergDataFile Vector)> taskDeletionVectors = [];
    private readonly Dictionary<IcebergFileIdentity, Func<Stream>> streamFactories = [];
    private readonly EqualityDeletePlan equality = new();
    internal bool HasDeletes => deletes.Count != 0 || deletionVectors.Count != 0 || equality.HasDeletes ||
        taskDeletes.Count != 0 || taskDeletionVectors.Count != 0 || equality.HasTaskDeletes;

    internal IcebergParquetFile Register(string path, JsonElement attributes, IReadOnlyDictionary<string, string> sources)
    {
        string filePath = attributes.GetProperty("filePath").GetString() ?? throw new ArgumentException("Missing Iceberg data file identity.");
        if (filePath.Length == 0) throw new ArgumentException("Missing Iceberg data file identity.");
        var fields = attributes.GetProperty("fields").EnumerateObject().ToDictionary(f => f.Name,
            f => new IcebergParquetFile.Column(f.Value.GetProperty("id").GetInt32(), f.Value.GetProperty("nullable").GetBoolean()),
            StringComparer.Ordinal);
        if (fields.Values.Any(field => field.Id <= 0) || fields.Values.Select(field => field.Id).Distinct().Count() != fields.Count)
            throw new ArgumentException("Invalid Iceberg data field IDs.");
        var file = new IcebergParquetFile(IcebergFileIdentity.Parse(path, attributes), fields)
        {
            OmittedGroups = attributes.TryGetProperty("omittedGroups", out var missing)
                ? missing.EnumerateArray().Select(group => group.GetInt32()).ToHashSet() : null
        };
        equality.Register(file, attributes, sources);
        foreach (var reference in attributes.GetProperty("positionDeletes").EnumerateArray())
        {
            string? name = reference.GetProperty("name").GetString();
            if (name is null || !sources.TryGetValue(name, out var source))
                throw new ArgumentException("Unknown Iceberg position delete source.");
            var delete = IcebergFileIdentity.Parse(source, reference);
            AddPosition(file, filePath, delete);
        }
        return file;
    }

    internal void AddEquality(IcebergParquetFile file, IcebergFileIdentity identity, IEnumerable<(int Id, string Name)> keys) =>
        equality.Add(file, identity, keys);

    internal void AddPosition(IcebergParquetFile file, string filePath, IcebergFileIdentity delete)
    {
        if (!deletes.TryGetValue(delete, out var targets))
            deletes.Add(delete, targets = new(StringComparer.Ordinal));
        if (!targets.TryGetValue(filePath, out var tasks))
            targets.Add(filePath, tasks = []);
        tasks.Add(file);
    }

    internal void AddDeletionVector(IcebergParquetFile file, IcebergDataFile vector) =>
        deletionVectors.Add((file, vector));

    internal void RegisterStreamFactory(IcebergFileIdentity identity, Func<Stream> factory) =>
        streamFactories.TryAdd(identity, factory);

    internal void AddTaskEquality(IcebergScanTask task, IcebergFileIdentity identity, IEnumerable<(int Id, string Name)> keys) =>
        equality.AddForTask(task, identity, keys);

    internal void AddTaskPosition(IcebergScanTask task, string filePath, IcebergFileIdentity delete)
    {
        if (!taskDeletes.TryGetValue(delete, out var targets))
            taskDeletes.Add(delete, targets = new(StringComparer.Ordinal));
        if (!targets.TryGetValue(filePath, out var tasks))
            targets.Add(filePath, tasks = []);
        tasks.Add(task);
    }

    internal void AddTaskDeletionVector(IcebergScanTask task, IcebergDataFile vector) =>
        taskDeletionVectors.Add((task, vector));

    internal sealed class TaskDeleteIndex(
        Dictionary<IcebergScanTask, IcebergRowDeletes> positionDeletes,
        Dictionary<IcebergScanTask, List<EqualityDeletePlan.LoadedEqualityGroup>> equalityGroups)
    {
        internal bool HasEqualityDeletes => equalityGroups.Count > 0;
        internal bool TaskHasEqualityDeletes(IcebergScanTask task) => equalityGroups.ContainsKey(task);

        internal IcebergRowDeletes? Bind(IcebergScanTask task, IcebergParquetFile target, ResourceAccount memory)
        {
            positionDeletes.TryGetValue(task, out var rowDeletes);
            if (!equalityGroups.TryGetValue(task, out var groups))
                return rowDeletes;
            rowDeletes ??= new IcebergRowDeletes();
            foreach (var group in groups)
            {
                int[] ordinals = new int[group.FieldIds.Length];
                for (int i = 0; i < group.FieldIds.Length; i++)
                    ordinals[i] = target.KeyOrdinal(group.FieldIds[i], group.KeyTypes[i]);
                memory.Reserve(256L + ordinals.Length * 4L);
                rowDeletes.Equalities.Add(new(group.Keys, ordinals));
            }
            return rowDeletes;
        }
    }

    internal TaskDeleteIndex LoadForTasks(EngineOptions options, ResourceAccount memory,
        CancellationToken token, QEngine.Iceberg.IIcebergFileIO? icebergFiles = null)
    {
        var index = new Dictionary<IcebergScanTask, IcebergRowDeletes>();
        int remainingRows = options.MaxStateRows;
        if (taskDeletionVectors.Count > 0)
        {
            if (icebergFiles is null)
                throw new InvalidDataException("Reading Iceberg v3 deletion vectors requires Iceberg FileIO.");
            var sliceRequests = new (string Path, long Offset, long Size)[taskDeletionVectors.Count];
            for (int i = 0; i < taskDeletionVectors.Count; i++)
            {
                var vector = taskDeletionVectors[i].Vector;
                sliceRequests[i] = (vector.FilePath, vector.ContentOffset!.Value, vector.ContentSizeInBytes!.Value);
            }
            var bitmaps = QEngine.Iceberg.IcebergDeletionVector.ReadSlicesAsync(
                icebergFiles, sliceRequests, maxPositions: long.MaxValue, cloneCached: false, token).AsTask().GetAwaiter().GetResult();
            for (int i = 0; i < taskDeletionVectors.Count; i++)
            {
                token.ThrowIfCancellationRequested();
                var (task, vector) = taskDeletionVectors[i];
                var roaring = bitmaps[i];
                if (roaring.Count != vector.RecordCount)
                    throw new InvalidDataException("Iceberg deletion vector cardinality differs from manifest record count.");
                long dataRows = task.Data.DataFile.RecordCount;
                if (roaring.TryGetMinMax(out long minRow, out long maxRow) && (minRow < 0 || maxRow >= dataRows))
                    throw new InvalidDataException("Iceberg deletion vector position is outside its data file.");
                if (!index.TryGetValue(task, out var bitmap))
                {
                    memory.Reserve(256);
                    index.Add(task, bitmap = new());
                }
                bitmap.Merge(roaring, memory);
            }
        }
        if (taskDeletes.Count > 0)
        {
            using var readOptions = ArrowReaderProperties.GetDefault();
            readOptions.BatchSize = options.BatchSize;
            readOptions.PreBuffer = false;
            foreach (var (delete, targets) in taskDeletes)
            {
                token.ThrowIfCancellationRequested();
                using var reader = streamFactories.TryGetValue(delete, out var factory)
                    ? new FileReader(factory(), arrowProperties: readOptions)
                    : new FileReader(delete.Path, arrowProperties: readOptions);
                delete.Validate(reader);
                var path = reader.Schema.GetFieldByName("file_path");
                var position = reader.Schema.GetFieldByName("pos");
                if (path is not { DataType: StringType or LargeStringType, IsNullable: false } ||
                    position is not { DataType: Int64Type, IsNullable: false })
                    throw new InvalidDataException("Invalid Iceberg position delete schema. Expected required file_path (string) and pos (long).");
                int pathIndex = IcebergParquetFile.PhysicalColumn(reader, "file_path", 2147483546);
                int positionIndex = IcebergParquetFile.PhysicalColumn(reader, "pos", 2147483545);
                using var batches = reader.GetRecordBatchReader(Enumerable.Range(0, reader.NumRowGroups).ToArray(), [pathIndex, positionIndex]);
                long records = 0;
                byte[]? lastPathUtf8 = null;
                List<IcebergScanTask>? lastTasks = null;
                while (true)
                {
                    token.ThrowIfCancellationRequested();
                    using var batch = batches.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult();
                    if (batch is null) break;
                    var paths = batch.Column(0);
                    var positions = (Int64Array)batch.Column(1);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        var bytes = paths is StringArray strings ? strings.GetBytes(i) : ((LargeStringArray)paths).GetBytes(i);
                        if (paths.IsNull(i) || bytes.IsEmpty || positions.GetValue(i) is not long row || row < 0)
                            throw new InvalidDataException("Invalid Iceberg position delete path or position.");
                        List<IcebergScanTask>? tasks;
                        if (lastPathUtf8 is not null && bytes.SequenceEqual(lastPathUtf8))
                        {
                            tasks = lastTasks;
                        }
                        else
                        {
                            targets.TryGetValue(StrictUtf8.GetString(bytes), out tasks);
                            lastPathUtf8 = bytes.ToArray();
                            lastTasks = tasks;
                        }
                        if (tasks is null) continue;
                        foreach (var task in tasks)
                        {
                            if (row >= task.Data.DataFile.RecordCount) throw new InvalidDataException("Iceberg position delete is outside its data file.");
                            if (!index.TryGetValue(task, out var bitmap))
                            {
                                memory.Reserve(256);
                                index.Add(task, bitmap = new());
                            }
                            bitmap.Add(row, memory);
                        }
                    }
                    records = checked(records + batch.Length);
                }
                if (records != delete.Rows) throw new InvalidDataException("Iceberg position delete record count differs from the manifest.");
            }
        }
        var eqGroups = equality.LoadForTasks(options.BatchSize, memory, ref remainingRows, token, streamFactories);
        return new TaskDeleteIndex(index, eqGroups);
    }

    internal Dictionary<IcebergParquetFile, IcebergRowDeletes> Load(EngineOptions options, ResourceAccount memory,
        CancellationToken token, QEngine.Iceberg.IIcebergFileIO? icebergFiles = null)
    {
        var index = new Dictionary<IcebergParquetFile, IcebergRowDeletes>();
        int remainingRows = options.MaxStateRows;
        if (deletionVectors.Count > 0)
        {
            if (icebergFiles is null)
                throw new InvalidDataException("Reading Iceberg v3 deletion vectors requires Iceberg FileIO.");
            var sliceRequests = new (string Path, long Offset, long Size)[deletionVectors.Count];
            for (int i = 0; i < deletionVectors.Count; i++)
            {
                var vector = deletionVectors[i].Vector;
                sliceRequests[i] = (vector.FilePath, vector.ContentOffset!.Value, vector.ContentSizeInBytes!.Value);
            }
            var bitmaps = QEngine.Iceberg.IcebergDeletionVector.ReadSlicesAsync(
                icebergFiles, sliceRequests, maxPositions: long.MaxValue, cloneCached: false, token).AsTask().GetAwaiter().GetResult();
            for (int i = 0; i < deletionVectors.Count; i++)
            {
                token.ThrowIfCancellationRequested();
                var (file, vector) = deletionVectors[i];
                var roaring = bitmaps[i];
                if (roaring.Count != vector.RecordCount)
                    throw new InvalidDataException("Iceberg deletion vector cardinality differs from manifest record count.");
                if (roaring.TryGetMinMax(out long minRow, out long maxRow) && (minRow < 0 || maxRow >= file.Rows))
                    throw new InvalidDataException("Iceberg deletion vector position is outside its data file.");
                if (!index.TryGetValue(file, out var bitmap))
                {
                    memory.Reserve(256);
                    index.Add(file, bitmap = new());
                }
                bitmap.Merge(roaring, memory);
            }
        }
        using var readOptions = ArrowReaderProperties.GetDefault();
        readOptions.BatchSize = options.BatchSize;
        readOptions.PreBuffer = false;
        foreach (var (delete, targets) in deletes)
        {
            token.ThrowIfCancellationRequested();
            using var reader = new FileReader(delete.Path, arrowProperties: readOptions);
            delete.Validate(reader);
            var path = reader.Schema.GetFieldByName("file_path");
            var position = reader.Schema.GetFieldByName("pos");
            if (path is not { DataType: StringType or LargeStringType, IsNullable: false } ||
                position is not { DataType: Int64Type, IsNullable: false })
                throw new InvalidDataException("Invalid Iceberg position delete schema. Expected required file_path (string) and pos (long).");
            int pathIndex = IcebergParquetFile.PhysicalColumn(reader, "file_path", 2147483546);
            int positionIndex = IcebergParquetFile.PhysicalColumn(reader, "pos", 2147483545);
            using var batches = reader.GetRecordBatchReader(Enumerable.Range(0, reader.NumRowGroups).ToArray(), [pathIndex, positionIndex]);
            long records = 0;
            byte[]? lastPathUtf8 = null;
            List<IcebergParquetFile>? lastFiles = null;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                using var batch = batches.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult();
                if (batch is null) break;
                var paths = batch.Column(0);
                var positions = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    var bytes = paths is StringArray strings ? strings.GetBytes(i) : ((LargeStringArray)paths).GetBytes(i);
                    if (paths.IsNull(i) || bytes.IsEmpty || positions.GetValue(i) is not long row || row < 0)
                        throw new InvalidDataException("Invalid Iceberg position delete path or position.");
                    List<IcebergParquetFile>? files;
                    if (lastPathUtf8 is not null && bytes.SequenceEqual(lastPathUtf8))
                    {
                        files = lastFiles;
                    }
                    else
                    {
                        targets.TryGetValue(StrictUtf8.GetString(bytes), out files);
                        lastPathUtf8 = bytes.ToArray();
                        lastFiles = files;
                    }
                    if (files is null) continue;
                    foreach (var file in files)
                    {
                        if (row >= file.Rows) throw new InvalidDataException("Iceberg position delete is outside its data file.");
                        if (!index.TryGetValue(file, out var bitmap))
                        {
                            memory.Reserve(256);
                            index.Add(file, bitmap = new());
                        }
                        bitmap.Add(row, memory);
                    }
                }
                records = checked(records + batch.Length);
            }
            if (records != delete.Rows) throw new InvalidDataException("Iceberg position delete record count differs from the manifest.");
        }
        equality.Load(index, options.BatchSize, memory, ref remainingRows, token);
        return index;
    }

    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
}

// Compact Roaring64 position-delete index with exact ResourceAccount byte tracking.
internal sealed class IcebergRowDeletes
{
    private readonly Roaring64Bitmap positions = new();
    private long reservedBytes;
    internal List<EqualityMatch> Equalities { get; } = [];

    internal bool Contains(long position, RecordBatch batch, int row)
    {
        if (Contains(position)) return true;
        foreach (var equality in Equalities)
            if (equality.Matches(batch, row)) return true;
        return false;
    }

    internal bool Add(long row, ResourceAccount memory)
    {
        if (!positions.Add(row)) return false;
        SyncMemory(memory);
        return true;
    }

    internal void Merge(Roaring64Bitmap other, ResourceAccount memory)
    {
        positions.UnionWith(other);
        SyncMemory(memory);
    }

    internal bool Contains(long row) => positions.Contains(row);

    private void SyncMemory(ResourceAccount memory)
    {
        long current = positions.EstimatedMemoryBytes;
        if (current > reservedBytes)
        {
            memory.Reserve(current - reservedBytes);
            reservedBytes = current;
        }
    }
}
