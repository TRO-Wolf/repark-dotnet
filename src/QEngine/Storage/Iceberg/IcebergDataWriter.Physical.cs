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
            using var builder = new WriterPropertiesBuilder();
            _properties = builder.DisableDictionary().MaxRowGroupLength(options.RowGroupRows).Compression(Compression.Snappy).Build();
            using var arrowBuilder = new ArrowWriterPropertiesBuilder();
            _arrowProperties = arrowBuilder.StoreSchema().UseThreads(false).Build();
        }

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
            try { writer = new FileWriter(stream, _schema, _properties, _arrowProperties, leaveOpen: true); }
            catch { stream.Dispose(); throw; }
            var file = new PhysicalFile(path, stream, writer, new FileMetrics(_bindings, _options.MaxBoundBytes));
            _open.Add(file);
            Account(file);
            return file;
        }

        internal void Append(PhysicalFile file, RecordBatch batch, IncrementalHash? digest = null)
        {
            _token.ThrowIfCancellationRequested();
            file.Metrics.Observe(batch, digest, _token);
            file.Metrics.SplitOffsets.Add(file.Stream.Position);
            file.Writer.WriteRecordBatch(batch, batch.Length);
            Account(file);
            _token.ThrowIfCancellationRequested();
        }

        internal void AppendChunks(PhysicalFile file, List<RecordBatch> chunks, int rows)
        {
            foreach (var chunk in chunks) file.Metrics.Observe(chunk, null, _token);
            _token.ThrowIfCancellationRequested();
            file.Metrics.SplitOffsets.Add(file.Stream.Position);
            file.Writer.WriteTable(Table.TableFromRecordBatches(_schema, chunks), rows);
            Account(file);
            _token.ThrowIfCancellationRequested();
        }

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
