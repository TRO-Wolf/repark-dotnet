using System.Buffers.Binary;
using System.Security.Cryptography;
using Encoding = System.Text.Encoding;
using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine;

/// <summary>Bounds logical row-group input, individual values, file metadata and returned file descriptors.</summary>
public sealed record IcebergDataWriteOptions
{
    public int RowGroupRows { get; init; } = 65_536;
    public long RowGroupBytes { get; init; } = 8L << 20;
    public long TargetFileSizeBytes { get; init; } = 128L << 20;
    public int MaxRowGroupsPerFile { get; init; } = 128;
    public int MaxFiles { get; init; } = 10_000;
    public int MaxValueBytes { get; init; } = 1 << 20;
    /// <summary>Omit both bounds for a column if any value exceeds this size; counts remain exact.</summary>
    public int MaxBoundBytes { get; init; } = 16 << 10;
    public long MaxStageBytes { get; init; } = long.MaxValue;
    public int MaxPartitions { get; init; } = 1024;
    public long MaxPartitionKeyBytes { get; init; } = 16L << 20;
    /// <summary>Maximum simultaneously open partition files; least recently used files close under pressure.</summary>
    public int MaxOpenFiles { get; init; } = 32;
    /// <summary>Bounds retained partition buffers, including conservative object overhead.</summary>
    public long MaxBufferedBytes { get; init; } = 64L << 20;
    /// <summary>Parquet compression codec: zstd (default), snappy, gzip, lz4, uncompressed/none.</summary>
    public string CompressionCodec { get; init; } = "zstd";
    /// <summary>Enable Parquet dictionary encoding (true by default for smaller files and faster scans).</summary>
    public bool EnableDictionary { get; init; } = true;
    /// <summary>Default Iceberg column metrics mode (none, counts, truncate(N), full).</summary>
    public string MetricsDefaultMode { get; init; } = "truncate(16)";
    /// <summary>Optional per-column Iceberg metrics mode overrides keyed by dot-separated column path.</summary>
    public IReadOnlyDictionary<string, string>? MetricsColumnModes { get; init; }
    /// <summary>Iceberg sort order ID stamped onto produced IcebergDataFile descriptors.</summary>
    public int SortOrderId { get; init; } = 0;

    internal void Validate()
    {
        if (RowGroupRows <= 0 || RowGroupBytes <= 0 || TargetFileSizeBytes <= 0 || MaxRowGroupsPerFile <= 0 ||
            MaxFiles <= 0 || MaxValueBytes <= 0 || MaxBoundBytes <= 0 || MaxStageBytes <= 0 ||
            MaxPartitions <= 0 || MaxPartitionKeyBytes <= 0 || MaxOpenFiles <= 0 || MaxBufferedBytes <= 0 ||
            SortOrderId < 0)
            throw new ArgumentOutOfRangeException(nameof(IcebergDataWriteOptions), "Iceberg writer limits must be positive.");
    }

    /// <summary>Apply standard Iceberg table write.* properties onto base writer options.</summary>
    public static IcebergDataWriteOptions FromTableProperties(
        IReadOnlyDictionary<string, string>? properties,
        IcebergDataWriteOptions? baseOptions = null,
        int sortOrderId = 0)
    {
        var result = (baseOptions ?? new IcebergDataWriteOptions()) with { SortOrderId = Math.Max(0, sortOrderId) };
        if (properties is null || properties.Count == 0) return result;
        if (properties.TryGetValue("write.target-file-size-bytes", out var targetSizeStr) &&
            long.TryParse(targetSizeStr, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long targetSize) &&
            targetSize > 0)
            result = result with { TargetFileSizeBytes = Math.Min(targetSize, result.MaxStageBytes) };
        if (properties.TryGetValue("write.parquet.row-group-size-bytes", out var rgSizeStr) &&
            long.TryParse(rgSizeStr, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long rgSize) &&
            rgSize > 0)
            result = result with { RowGroupBytes = Math.Min(rgSize, Math.Max(result.RowGroupBytes, 128L << 20)) };
        if (properties.TryGetValue("write.parquet.compression-codec", out var codec) &&
            !string.IsNullOrWhiteSpace(codec))
            result = result with { CompressionCodec = codec.Trim().ToLowerInvariant() };
        if (properties.TryGetValue("write.parquet.dict-size-bytes", out var dictSizeStr) &&
            long.TryParse(dictSizeStr, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long dictSize) &&
            dictSize == 0)
            result = result with { EnableDictionary = false };
        if (properties.TryGetValue("write.metadata.metrics.default", out var defaultMetrics) &&
            !string.IsNullOrWhiteSpace(defaultMetrics))
            result = result with { MetricsDefaultMode = defaultMetrics.Trim().ToLowerInvariant() };
        const string colPrefix = "write.metadata.metrics.column.";
        Dictionary<string, string>? colModes = null;
        foreach (var (k, v) in properties)
        {
            if (!k.StartsWith(colPrefix, StringComparison.Ordinal) || string.IsNullOrWhiteSpace(v)) continue;
            string colPath = k[colPrefix.Length..];
            if (colPath.Length == 0) continue;
            (colModes ??= new(StringComparer.Ordinal))[colPath] = v.Trim().ToLowerInvariant();
        }
        if (colModes is not null)
            result = result with { MetricsColumnModes = colModes };
        return result;
    }
}

public sealed record IcebergDataWriteResult(IReadOnlyList<IcebergDataFile> Files, string InputSha256, long RecordCount);

/// <summary>
/// Streams a relation to attempt-owned, unpartitioned Parquet files. The caller supplies a trusted local
/// directory and publishes the returned descriptors separately. Failed/cancelled attempts remove only
/// files created by this call. Target file size is a rolling threshold checked after each row group.
/// </summary>
public static partial class IcebergDataWriter
{
    public static IReadOnlyList<IcebergDataFile> Write(Relation input, IcebergSchema schema, string directory,
        CancellationToken cancellationToken = default, IcebergDataWriteOptions? options = null) =>
        WriteWithDigest(input, schema, directory, cancellationToken, options).Files;

    public static IcebergDataWriteResult WriteWithDigest(Relation input, IcebergSchema schema, string directory,
        CancellationToken cancellationToken = default, IcebergDataWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        options ??= new();
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        var (arrow, bindings) = Bind(input.Schema, schema);
        using var digest = StartDigest(schema);
        using var output = new PhysicalWriteSession(arrow, bindings, directory, options, cancellationToken);
        PhysicalFile? file = null;
        long totalRows = 0;
        foreach (var batch in input.Read(cancellationToken))
        {
            using var owner = new BatchOwner(batch);
            cancellationToken.ThrowIfCancellationRequested();
            ValidateBatch(batch, input.Schema);
            for (var offset = 0; offset < batch.Length;)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var count = GroupLength(batch, bindings, offset, options, cancellationToken);
                using var normalized = Normalize(owner, arrow, bindings, offset, count, cancellationToken);
                file ??= output.Open();
                output.Append(file, normalized, digest);
                totalRows = checked(totalRows + count);
                offset += count;
                if (file.ShouldRoll(options))
                { output.Finish(file); file = null; }
            }
        }
        if (file is not null) output.Finish(file);
        cancellationToken.ThrowIfCancellationRequested();
        var result = new IcebergDataWriteResult(output.Files.AsReadOnly(), FinishDigest(digest, totalRows), totalRows);
        output.Succeeded = true;
        return result;
    }

    /// <summary>
    /// Hash the logical ordered input using target IDs/types and framed binary values. The result is
    /// independent of file names, source column order, compression and Arrow batch boundaries.
    /// This consumes the relation once; a later write requires a repeatable relation.
    /// </summary>
    public static string ComputeInputDigest(Relation input, IcebergSchema schema,
        CancellationToken cancellationToken = default, IcebergDataWriteOptions? options = null) =>
        ComputeInputDigestCore(input, schema, null, cancellationToken, options);

    /// <summary>Hash ordered logical input and validate the target partition routes without staging files.</summary>
    public static string ComputeInputDigest(Relation input, IcebergSchema schema, IcebergPartitionSpec spec,
        CancellationToken cancellationToken, IcebergDataWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(spec);
        return ComputeInputDigestCore(input, schema, spec, cancellationToken, options);
    }

    private static string ComputeInputDigestCore(Relation input, IcebergSchema schema, IcebergPartitionSpec? spec,
        CancellationToken cancellationToken, IcebergDataWriteOptions? options)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(schema);
        options ??= new();
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        var (arrow, bindings) = Bind(input.Schema, schema);
        if (spec is not null)
            foreach (var field in spec.Fields) _ = Route(schema, field);
        using var digest = StartDigest(schema);
        long rows = 0;
        foreach (var batch in input.Read(cancellationToken))
        {
            using var owner = new BatchOwner(batch);
            cancellationToken.ThrowIfCancellationRequested();
            ValidateBatch(batch, input.Schema);
            for (var offset = 0; offset < batch.Length;)
            {
                var count = GroupLength(batch, bindings, offset, options, cancellationToken);
                using var normalized = Normalize(owner, arrow, bindings, offset, count, cancellationToken);
                FileMetrics.HashRows(normalized, bindings, digest, cancellationToken);
                rows = checked(rows + count);
                offset += count;
            }
        }
        cancellationToken.ThrowIfCancellationRequested();
        return FinishDigest(digest, rows);
    }

    private static IncrementalHash StartDigest(IcebergSchema schema, bool legacyCreateEmpty = false)
    {
        var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var nested = !legacyCreateEmpty && schema.Fields.Any(field => field.Type is not IcebergPrimitiveType);
        digest.AppendData(nested ? "QEngine.Iceberg.input.v2"u8 : "QEngine.Iceberg.input.v1"u8);
        Span<byte> number = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(number, schema.SchemaId);
        digest.AppendData(number);
        BinaryPrimitives.WriteInt32LittleEndian(number, schema.Fields.Count);
        digest.AppendData(number);
        foreach (var field in schema.Fields)
        {
            BinaryPrimitives.WriteInt32LittleEndian(number, field.Id);
            digest.AppendData(number);
            HashBytes(digest, Encoding.UTF8.GetBytes(field.Name));
            HashBytes(digest, Encoding.UTF8.GetBytes(field.Type.Name));
            digest.AppendData(field.Required ? new byte[] { 1 } : new byte[] { 0 });
            if (nested) HashNestedType(digest, field.Type);
        }
        return digest;
    }

    private static void HashBytes(IncrementalHash digest, ReadOnlySpan<byte> bytes)
    {
        Span<byte> length = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(length, bytes.Length);
        digest.AppendData(length);
        digest.AppendData(bytes);
    }
    private static string FinishDigest(IncrementalHash digest, long rows)
    {
        Span<byte> count = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(count, rows);
        digest.AppendData(count);
        return Convert.ToHexStringLower(digest.GetHashAndReset());
    }

    private static int GroupLength(RecordBatch batch, Binding[] bindings, int offset, IcebergDataWriteOptions options, CancellationToken token,
        long[]? rowSizes = null)
    {
        var maximum = Math.Min(options.RowGroupRows, batch.Length - offset);
        long bytes = 0;
        var count = 0;
        for (; count < maximum; count++)
        {
            token.ThrowIfCancellationRequested();
            long rowBytes = 0;
            foreach (var binding in bindings)
            {
                var array = binding.Ordinal < 0 ? null : batch.Column(binding.Ordinal);
                long size = binding.Iceberg.Type is IcebergPrimitiveType
                    ? PrimitiveBytes(binding, array, offset + count, options)
                    : NestedBytes(binding, array, offset + count, options, token);
                rowBytes = checked(rowBytes + size);
            }
            if (rowBytes > options.RowGroupBytes) throw new InvalidDataException("Iceberg input row exceeds the writer's row-group byte limit.");
            if (rowBytes > options.RowGroupBytes - bytes) break;
            if (rowSizes is not null) rowSizes[count] = rowBytes;
            bytes += rowBytes;
        }
        return count;
    }
}
