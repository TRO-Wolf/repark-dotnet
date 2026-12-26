using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;

namespace RePark;

internal static class ParquetEstimates
{
    internal static RelationEstimate? Read(FileReader reader, Schema schema, IReadOnlyDictionary<string, int> physical,
        JsonElement? predicate, int batchSize, CancellationToken token)
    {
        if (physical.Values.Any(index => index < 0)) return null;
        int lastColumn = physical.Count == 0 ? -1 : physical.Values.Max();
        long bytesPerRow = 0;
        long bitmaps = 0;
        var strings = new List<int>();
        foreach (var field in schema.FieldsList)
        {
            token.ThrowIfCancellationRequested();
            if (field.DataType is NullType) continue;
            if (field.IsNullable) bitmaps++;
            switch (field.DataType)
            {
                case Int32Type or Date32Type or FloatType:
                    bytesPerRow += sizeof(int);
                    break;
                case Int64Type or DoubleType or TimestampType:
                    bytesPerRow += sizeof(long);
                    break;
                case Decimal128Type:
                    bytesPerRow += 16;
                    break;
                case BooleanType:
                    bitmaps++;
                    break;
                case StringType:
                    strings.Add(physical[field.Name]);
                    break;
                default:
                    return null;
            }
        }

        var mayMatch = predicate is { } expr ? ParquetPruning.Bind(expr, schema, physical) : null;
        using var parquet = reader.ParquetReader;
        using var footer = parquet.FileMetaData;
        long totalRows = footer.NumRows;
        if (totalRows < 0) return null;
        long seenRows = 0;
        long selectedRows = 0, predictedRows = 0;
        var ranges = ParquetSelectivity.Ranges(predicate, schema, physical);
        Int128 bytes = 0;
        for (int i = 0; i < reader.NumRowGroups; i++)
        {
            token.ThrowIfCancellationRequested();
            using var group = parquet.RowGroup(i);
            var metadata = group.MetaData;
            long rows = metadata.NumRows;
            if (rows < 0 || rows > totalRows - seenRows || lastColumn >= metadata.NumColumns) return null;
            seenRows += rows;
            if (rows == 0 || mayMatch is not null && !mayMatch(metadata)) continue;
            selectedRows += rows;
            predictedRows += ParquetSelectivity.Predict(ranges, metadata, rows);

            long fullBatches = rows / batchSize;
            int tail = (int)(rows % batchSize);
            long batches = fullBatches + (tail == 0 ? 0 : 1);
            long bitmapBytes = fullBatches * ((batchSize + 7L) / 8) + (tail + 7L) / 8;
            bytes += (Int128)rows * bytesPerRow + (Int128)bitmapBytes * bitmaps;
            bytes += ((Int128)rows + batches) * sizeof(int) * strings.Count;
            foreach (int index in strings)
            {
                token.ThrowIfCancellationRequested();
                using var chunk = metadata.GetColumnChunkMetaData(index);
                long? unencoded = chunk.SizeStatistics?.UnencodedByteArrayDataBytes;
                // Older writers may omit the decoded payload size. Even the
                // uncompressed chunk can be small when dictionary codes repeat.
                bytes += unencoded is >= 0 ? unencoded.Value :
                    Int128.Max(chunk.TotalUncompressedSize, (Int128)16 * rows);
            }
        }

        token.ThrowIfCancellationRequested();
        if (seenRows != totalRows) return null;
        long inputBytes = (long)Int128.Min(bytes, long.MaxValue);
        var estimate = new RelationEstimate(selectedRows, inputBytes, predicate is null, "parquet-footer");
        return predictedRows == selectedRows ? estimate : estimate with
        {
            PredictedRows = predictedRows,
            PredictedBytes = (long)((Int128)inputBytes * predictedRows / selectedRows)
        };
    }
}
