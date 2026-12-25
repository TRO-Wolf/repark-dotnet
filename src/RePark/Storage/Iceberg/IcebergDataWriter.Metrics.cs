using System.Numerics;
using System.Security.Cryptography;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    private sealed class FileMetrics
    {
        private readonly Binding[] _bindings;
        private readonly ColumnMetrics[] _columns;
        private readonly (Binding Binding, bool IsVariantChild, bool CountValues)[] _physicalLeaves;
        private readonly Binding[] _unrepeatedLeaves;
        private readonly IcebergDataWriteOptions _options;
        private long _rows;

        internal FileMetrics(Binding[] bindings, int maxBoundBytes)
            : this(bindings, new IcebergDataWriteOptions { MaxBoundBytes = maxBoundBytes }) { }

        internal FileMetrics(Binding[] bindings, IcebergDataWriteOptions options)
        {
            _bindings = bindings;
            _options = options;
            var leaves = MetricLeaves(bindings).ToArray();
            var physicalList = new List<(Binding, bool, bool)>(leaves.Length);
            foreach (var leaf in leaves)
            {
                if (leaf.Iceberg.Type.Name == "variant")
                {
                    // Parquet VARIANT group has two ID-less binary children: metadata and value.
                    physicalList.Add((leaf, true, true));
                    physicalList.Add((leaf, true, false));
                }
                else
                {
                    physicalList.Add((leaf, false, true));
                }
            }
            _physicalLeaves = physicalList.ToArray();
            var unrepeatedWithPaths = UnrepeatedMetricLeavesWithPaths(bindings, "").ToArray();
            _unrepeatedLeaves = unrepeatedWithPaths.Select(p => p.Binding).ToArray();
            var defaultMode = ParseMetricsMode(options.MetricsDefaultMode);
            _columns = unrepeatedWithPaths.Select(p =>
            {
                var mode = options.MetricsColumnModes is not null && options.MetricsColumnModes.TryGetValue(p.Path, out var overrideText)
                    ? ParseMetricsMode(overrideText)
                    : defaultMode;
                return new ColumnMetrics(p.Binding.Iceberg.Id, options.MaxBoundBytes, p.Binding.Iceberg.Type.Name, mode);
            }).ToArray();
        }
        internal List<long> SplitOffsets { get; } = new();

        internal void Observe(RecordBatch batch, IncrementalHash? digest, CancellationToken token)
        {
            ObserveMetricsBatch(batch, _bindings, _columns, digest, token);
            _rows = checked(_rows + batch.Length);
        }

        internal static void HashRows(RecordBatch batch, Binding[] bindings, IncrementalHash digest, CancellationToken token) =>
            ObserveMetricsBatch(batch, bindings, null, digest, token);

        internal IcebergDataFile Complete(string path)
        {
            var sizes = new Dictionary<int, long>();
            foreach (var leaf in _physicalLeaves) sizes.TryAdd(leaf.Binding.Iceberg.Id, 0L);
            var countsIncluded = _columns.Where(c => c.CollectCounts).Select(c => c.Id).ToHashSet();
            var values = _unrepeatedLeaves.Where(b => countsIncluded.Contains(b.Iceberg.Id))
                .ToDictionary(binding => binding.Iceberg.Id, _ => 0L);
            using var reader = new FileReader(path);
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            if (metadata.NumRows != _rows || metadata.NumColumns != _physicalLeaves.Length || metadata.NumRowGroups != SplitOffsets.Count)
                throw new InvalidDataException("Written Iceberg Parquet footer does not match the input rows or schema.");
            for (var column = 0; column < _physicalLeaves.Length; column++)
            {
                using var node = metadata.Schema.Column(column).SchemaNode;
                if (!_physicalLeaves[column].IsVariantChild && node.FieldId != _physicalLeaves[column].Binding.Iceberg.Id)
                    throw new InvalidDataException("Parquet writer did not preserve the Iceberg field ID.");
            }
            for (var group = 0; group < metadata.NumRowGroups; group++)
            {
                using var groupReader = parquet.RowGroup(group);
                var rowGroup = groupReader.MetaData;
                for (var column = 0; column < _physicalLeaves.Length; column++)
                {
                    using var chunk = rowGroup.GetColumnChunkMetaData(column);
                    var id = _physicalLeaves[column].Binding.Iceberg.Id;
                    sizes[id] = checked(sizes[id] + chunk.TotalCompressedSize);
                    if (_physicalLeaves[column].CountValues && values.TryGetValue(id, out var count))
                        values[id] = checked(count + chunk.NumValues);
                }
            }
            if (values.Values.Any(count => count != _rows))
                throw new InvalidDataException("Written Iceberg Parquet leaf counts do not match the input rows.");
            foreach (var column in _columns) column.FinishBounds();
            return new IcebergDataFile
            {
                Content = IcebergFileContent.Data, FileFormat = "PARQUET", FilePath = new Uri(path).AbsoluteUri,
                Partition = new Dictionary<int, object?>().AsReadOnly(), RecordCount = _rows,
                FileSizeInBytes = new FileInfo(path).Length, ColumnSizes = sizes.AsReadOnly(),
                ValueCounts = values.AsReadOnly(),
                NullValueCounts = _columns.Where(c => c.CollectCounts).ToDictionary(column => column.Id, column => column.Nulls).AsReadOnly(),
                NaNValueCounts = _columns.Where((c, column) => c.CollectCounts && _unrepeatedLeaves[column].Arrow.DataType is FloatType or DoubleType)
                    .ToDictionary(column => column.Id, column => column.NaNs).AsReadOnly(),
                LowerBounds = _columns.Where((column, i) => column.Lower is not null && SupportsBounds(_unrepeatedLeaves[i].Iceberg.Type))
                    .ToDictionary(column => column.Id, column => column.Lower!).AsReadOnly(),
                UpperBounds = _columns.Where((column, i) => column.Upper is not null && SupportsBounds(_unrepeatedLeaves[i].Iceberg.Type))
                    .ToDictionary(column => column.Id, column => column.Upper!).AsReadOnly(),
                SplitOffsets = SplitOffsets.AsReadOnly(), SortOrderId = _options.SortOrderId
            };
        }

        private static bool SupportsBounds(IcebergType type) =>
            type is IcebergPrimitiveType p && p.Name is not ("variant" or "unknown") && !p.IsGeospatial;
    }

    internal readonly record struct ColumnMetricsMode(bool CollectCounts, bool CollectBounds, int? TruncateLength);

    internal static ColumnMetricsMode ParseMetricsMode(string? text)
    {
        if (string.IsNullOrWhiteSpace(text)) return new(true, true, 16);
        string mode = text.Trim().ToLowerInvariant();
        if (mode == "none") return new(false, false, null);
        if (mode == "counts") return new(true, false, null);
        if (mode == "full") return new(true, true, null);
        if (mode.StartsWith("truncate(", StringComparison.Ordinal) && mode.EndsWith(')'))
        {
            if (int.TryParse(mode.AsSpan("truncate(".Length, mode.Length - "truncate(".Length - 1),
                    System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int n) && n > 0)
                return new(true, true, n);
        }
        throw new ArgumentException($"Unsupported Iceberg metrics mode '{text}'.");
    }

    private sealed partial class ColumnMetrics(int id, int maxBoundBytes, string icebergTypeName, ColumnMetricsMode mode)
    {
        private BigInteger? _minimumDecimal;
        private BigInteger? _maximumDecimal;
        private bool _omitBounds = !mode.CollectBounds;
        internal int Id { get; } = id;
        internal bool CollectCounts => mode.CollectCounts;
        internal long Nulls { get; private set; }
        internal long NaNs { get; private set; }
        internal byte[]? Lower { get; private set; }
        internal byte[]? Upper { get; private set; }

        internal void ObserveDecimal(IcebergDecimal value, byte[] encoded)
        {
            if (!FitsBound(encoded.Length)) return;
            if (_minimumDecimal is null || value.UnscaledValue.CompareTo(_minimumDecimal.Value) < 0)
                (_minimumDecimal, Lower) = (value.UnscaledValue, encoded);
            if (_maximumDecimal is null || value.UnscaledValue.CompareTo(_maximumDecimal.Value) > 0)
                (_maximumDecimal, Upper) = (value.UnscaledValue, encoded);
        }
    }
}
