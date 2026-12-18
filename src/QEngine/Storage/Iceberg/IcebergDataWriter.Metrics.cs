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
        private readonly Binding[] _leaves;
        private readonly Binding[] _unrepeatedLeaves;
        private long _rows;

        internal FileMetrics(Binding[] bindings, int maxBoundBytes)
        {
            _bindings = bindings;
            _leaves = MetricLeaves(bindings).ToArray();
            _unrepeatedLeaves = UnrepeatedMetricLeaves(bindings).ToArray();
            _columns = _unrepeatedLeaves.Select(binding => new ColumnMetrics(binding.Iceberg.Id, maxBoundBytes)).ToArray();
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
            var sizes = _leaves.ToDictionary(binding => binding.Iceberg.Id, _ => 0L);
            var values = _unrepeatedLeaves.ToDictionary(binding => binding.Iceberg.Id, _ => 0L);
            using var reader = new FileReader(path);
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            if (metadata.NumRows != _rows || metadata.NumColumns != _leaves.Length || metadata.NumRowGroups != SplitOffsets.Count)
                throw new InvalidDataException("Written Iceberg Parquet footer does not match the input rows or schema.");
            for (var column = 0; column < _leaves.Length; column++)
            {
                using var node = metadata.Schema.Column(column).SchemaNode;
                if (node.FieldId != _leaves[column].Iceberg.Id)
                    throw new InvalidDataException("Parquet writer did not preserve the Iceberg field ID.");
            }
            for (var group = 0; group < metadata.NumRowGroups; group++)
            {
                using var groupReader = parquet.RowGroup(group);
                var rowGroup = groupReader.MetaData;
                for (var column = 0; column < _leaves.Length; column++)
                {
                    using var chunk = rowGroup.GetColumnChunkMetaData(column);
                    var id = _leaves[column].Iceberg.Id;
                    sizes[id] = checked(sizes[id] + chunk.TotalCompressedSize);
                    if (values.TryGetValue(id, out var count)) values[id] = checked(count + chunk.NumValues);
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
                NullValueCounts = _columns.ToDictionary(column => column.Id, column => column.Nulls).AsReadOnly(),
                NaNValueCounts = _columns.Where((_, column) => _unrepeatedLeaves[column].Arrow.DataType is FloatType or DoubleType)
                    .ToDictionary(column => column.Id, column => column.NaNs).AsReadOnly(),
                LowerBounds = _columns.Where((column, i) => column.Lower is not null && SupportsBounds(_unrepeatedLeaves[i].Iceberg.Type))
                    .ToDictionary(column => column.Id, column => column.Lower!).AsReadOnly(),
                UpperBounds = _columns.Where((column, i) => column.Upper is not null && SupportsBounds(_unrepeatedLeaves[i].Iceberg.Type))
                    .ToDictionary(column => column.Id, column => column.Upper!).AsReadOnly(),
                SplitOffsets = SplitOffsets.AsReadOnly(), SortOrderId = 0
            };
        }

        private static bool SupportsBounds(IcebergType type) =>
            type is IcebergPrimitiveType p && p.Name is not ("variant" or "unknown") && !p.IsGeospatial;
    }

    private sealed partial class ColumnMetrics(int id, int maxBoundBytes)
    {
        private BigInteger? _minimumDecimal;
        private BigInteger? _maximumDecimal;
        private bool _omitBounds;
        internal int Id { get; } = id;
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
