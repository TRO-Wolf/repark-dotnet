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
    private readonly EqualityDeletePlan equality = new();
    internal bool HasDeletes => deletes.Count != 0 || deletionVectors.Count != 0 || equality.HasDeletes;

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

    internal Dictionary<IcebergParquetFile, IcebergRowDeletes> Load(EngineOptions options, ResourceAccount memory,
        CancellationToken token, QEngine.Iceberg.IIcebergFileIO? icebergFiles = null)
    {
        var index = new Dictionary<IcebergParquetFile, IcebergRowDeletes>();
        int remainingRows = options.MaxStateRows;
        if (deletionVectors.Count > 0)
        {
            if (icebergFiles is null)
                throw new InvalidDataException("Reading Iceberg v3 deletion vectors requires Iceberg FileIO.");
            foreach (var (file, vector) in deletionVectors)
            {
                token.ThrowIfCancellationRequested();
                var roaring = QEngine.Iceberg.IcebergDeletionVector.ReadSliceAsync(
                    icebergFiles, vector.FilePath, vector.ContentOffset!.Value, vector.ContentSizeInBytes!.Value,
                    options.MaxStateRows, token).AsTask().GetAwaiter().GetResult();
                if (roaring.Count != vector.RecordCount)
                    throw new InvalidDataException("Iceberg deletion vector cardinality differs from manifest record count.");
                if (!index.TryGetValue(file, out var bitmap))
                {
                    memory.Reserve(256);
                    index.Add(file, bitmap = new());
                }
                foreach (long row in roaring.EnumeratePositions())
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (row < 0 || row >= file.Rows)
                        throw new InvalidDataException("Iceberg deletion vector position is outside its data file.");
                    if (bitmap.Add(row, memory) && remainingRows-- == 0)
                        throw new StateLimitException("Iceberg deletion vectors exceeded maxStateRows.");
                }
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
            while (true)
            {
                token.ThrowIfCancellationRequested();
                using var batch = batches.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult();
                if (batch is null) break;
                var paths = batch.Column(0);
                var positions = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                {
                    token.ThrowIfCancellationRequested();
                    var bytes = paths is StringArray strings ? strings.GetBytes(i) : ((LargeStringArray)paths).GetBytes(i);
                    if (paths.IsNull(i) || bytes.IsEmpty || positions.GetValue(i) is not long row || row < 0)
                        throw new InvalidDataException("Invalid Iceberg position delete path or position.");
                    if (!targets.TryGetValue(StrictUtf8.GetString(bytes), out var files)) continue;
                    foreach (var file in files)
                    {
                        if (row >= file.Rows) throw new InvalidDataException("Iceberg position delete is outside its data file.");
                        if (!index.TryGetValue(file, out var bitmap))
                        {
                            memory.Reserve(256);
                            index.Add(file, bitmap = new());
                        }
                        if (bitmap.Add(row, memory) && remainingRows-- == 0)
                            throw new StateLimitException("Iceberg position deletes exceeded maxStateRows.");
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

// One dictionary entry per occupied 64-row block, including for very large row ordinals.
internal sealed class IcebergRowDeletes
{
    private readonly Dictionary<long, ulong> words = [];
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
        long block = row >> 6;
        ulong bit = 1UL << (int)(row & 63);
        if (!words.TryGetValue(block, out ulong word)) memory.Reserve(96);
        if ((word & bit) != 0) return false;
        words[block] = word | bit;
        return true;
    }

    internal bool Contains(long row) =>
        words.TryGetValue(row >> 6, out ulong word) && (word & (1UL << (int)(row & 63))) != 0;
}
