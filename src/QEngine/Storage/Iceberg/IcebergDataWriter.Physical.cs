using System.Security.Cryptography;
using Apache.Arrow;
using ParquetSharp;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    // Both routing paths share file ownership, footer validation and a single attempt-wide quota.
    private sealed class PhysicalWriteSession : IDisposable
    {
        private readonly Schema _schema;
        private readonly Schema _physicalSchema;
        private readonly int[]? _physicalOrdinals;
        private readonly Binding[] _bindings;
        private readonly string _root;
        private readonly IcebergDataWriteOptions _options;
        private readonly CancellationToken _token;
        private readonly WriterProperties _properties;
        private readonly ArrowWriterProperties _arrowProperties;
        private readonly List<string> _created = new();
        private readonly HashSet<PhysicalFile> _open = new();
        private long _stageBytes;

        internal PhysicalWriteSession(Schema schema, Binding[] bindings, string directory,
            IcebergDataWriteOptions options, CancellationToken token)
        {
            _schema = schema; _bindings = bindings; _root = Path.GetFullPath(directory); _options = options; _token = token;
            bool hasUnknown = bindings.Any(b => b.Iceberg.Type.Name == "unknown");
            if (hasUnknown)
            {
                var physFields = new List<Field>(bindings.Length);
                var physOrds = new List<int>(bindings.Length);
                for (int i = 0; i < bindings.Length; i++)
                {
                    if (bindings[i].Iceberg.Type.Name == "unknown") continue;
                    physFields.Add(schema.GetFieldByIndex(i));
                    physOrds.Add(i);
                }
                if (physFields.Count == 0)
                    throw new NotSupportedException("Writing Iceberg Parquet files with only 'unknown' columns is not supported.");
                _physicalSchema = new Schema(physFields, schema.Metadata);
                _physicalOrdinals = physOrds.ToArray();
            }
            else
            {
                _physicalSchema = schema;
                _physicalOrdinals = null;
            }
            using var builder = new WriterPropertiesBuilder();
            if (options.EnableDictionary) builder.EnableDictionary();
            else builder.DisableDictionary();
            _properties = builder.MaxRowGroupLength(options.RowGroupRows).Compression(ResolveCompression(options.CompressionCodec)).Build();
            using var arrowBuilder = new ArrowWriterPropertiesBuilder();
            _arrowProperties = arrowBuilder.StoreSchema().UseThreads(false).Build();
        }

        private static Compression ResolveCompression(string codec) => codec.ToLowerInvariant() switch
        {
            "zstd" => Compression.Zstd,
            "snappy" => Compression.Snappy,
            "gzip" => Compression.Gzip,
            "lz4" or "lz4_raw" => Compression.Lz4,
            "uncompressed" or "none" => Compression.Uncompressed,
            _ => throw new NotSupportedException($"Unsupported Parquet compression codec '{codec}'.")
        };

        internal List<IcebergDataFile> Files { get; } = new();
        internal bool Succeeded { get; set; }

        internal PhysicalFile Open()
        {
            _token.ThrowIfCancellationRequested();
            if (_created.Count >= _options.MaxFiles)
                throw new InvalidDataException("Iceberg data writer exceeded its file count limit.");
            Directory.CreateDirectory(_root);
            var path = Path.Combine(_root, $"data-{Guid.NewGuid():N}.parquet");
            // Record ownership only after CreateNew succeeds; never delete a pre-existing collision.
            var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
            _created.Add(path);
            FileWriter writer;
            try { writer = new FileWriter(stream, _physicalSchema, _properties, _arrowProperties, leaveOpen: true); }
            catch { stream.Dispose(); throw; }
            var file = new PhysicalFile(path, stream, writer, new FileMetrics(_bindings, _options));
            _open.Add(file);
            Account(file);
            return file;
        }

        internal void Append(PhysicalFile file, RecordBatch batch, IncrementalHash? digest = null)
        {
            _token.ThrowIfCancellationRequested();
            file.Metrics.Observe(batch, digest, _token);
            file.Metrics.SplitOffsets.Add(file.Stream.Position);
            if (_physicalOrdinals is null)
                file.Writer.WriteRecordBatch(batch, batch.Length);
            else
            {
                using var physical = ProjectPhysical(batch);
                file.Writer.WriteRecordBatch(physical, physical.Length);
            }
            Account(file);
            _token.ThrowIfCancellationRequested();
        }

        internal void AppendChunks(PhysicalFile file, List<RecordBatch> chunks, int rows)
        {
            foreach (var chunk in chunks) file.Metrics.Observe(chunk, null, _token);
            _token.ThrowIfCancellationRequested();
            file.Metrics.SplitOffsets.Add(file.Stream.Position);
            if (_physicalOrdinals is null)
            {
                file.Writer.WriteTable(Table.TableFromRecordBatches(_physicalSchema, chunks), rows);
            }
            else
            {
                var projected = new List<RecordBatch>(chunks.Count);
                try
                {
                    foreach (var chunk in chunks) projected.Add(ProjectPhysical(chunk));
                    file.Writer.WriteTable(Table.TableFromRecordBatches(_physicalSchema, projected), rows);
                }
                finally { foreach (var p in projected) p.Dispose(); }
            }
            Account(file);
            _token.ThrowIfCancellationRequested();
        }

        private RecordBatch ProjectPhysical(RecordBatch batch) =>
            new(_physicalSchema, _physicalOrdinals!.Select(i => ArrowArrayFactory.SliceShared(batch.Column(i), 0, batch.Length)), batch.Length);

        internal void Finish(PhysicalFile file, IReadOnlyDictionary<int, object?>? partition = null,
            IReadOnlyDictionary<int, string>? names = null)
        {
            _token.ThrowIfCancellationRequested();
            // Native Dispose suppresses Close failures. Descriptors require an explicit successful Close.
            file.Writer.Close();
            Account(file); // Includes this footer and every other still-open file's accounted bytes.
            file.Stream.Flush(flushToDisk: true);
            file.Dispose();
            _open.Remove(file);
            var completed = file.Metrics.Complete(file.Path);
            if (partition is not null) completed = completed with { Partition = partition, PartitionFieldNames = names! };
            Files.Add(completed);
        }

        private void Account(PhysicalFile file)
        {
            var bytes = file.Stream.Position;
            var added = bytes - file.AccountedBytes;
            if (added > _options.MaxStageBytes - _stageBytes)
                throw new InvalidDataException("Iceberg data writer exceeded the staging byte limit.");
            _stageBytes = checked(_stageBytes + added);
            file.AccountedBytes = bytes;
        }

        public void Dispose()
        {
            foreach (var file in _open) file.Dispose();
            _arrowProperties.Dispose();
            _properties.Dispose();
            if (!Succeeded)
                foreach (var path in _created)
                    try { File.Delete(path); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }
    }

    private sealed class PhysicalFile(string path, FileStream stream, FileWriter writer, FileMetrics metrics) : IDisposable
    {
        internal string Path { get; } = path;
        internal FileStream Stream { get; } = stream;
        internal FileWriter Writer { get; } = writer;
        internal FileMetrics Metrics { get; } = metrics;
        internal long AccountedBytes { get; set; }
        internal bool ShouldRoll(IcebergDataWriteOptions options) =>
            Stream.Position >= options.TargetFileSizeBytes || Metrics.SplitOffsets.Count >= options.MaxRowGroupsPerFile;
        public void Dispose() { Writer.Dispose(); Stream.Dispose(); }
    }
}
