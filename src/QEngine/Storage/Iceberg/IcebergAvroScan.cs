using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

/// <summary>Streams Iceberg Avro data files into Arrow RecordBatches by Iceberg field ID.</summary>
internal static class IcebergAvroScan
{
    internal static Relation Bind(
        string localPath,
        IcebergDataFile dataFile,
        IcebergNestedField[] logical,
        Schema dataSchema,
        IcebergParquetFile deleteTarget,
        int batchSize)
    {
        return new Relation(dataSchema, ct => ReadBatches(localPath, dataFile, logical, dataSchema, deleteTarget, batchSize, ct));
    }

    private static IEnumerable<RecordBatch> ReadBatches(
        string localPath,
        IcebergDataFile dataFile,
        IcebergNestedField[] logical,
        Schema dataSchema,
        IcebergParquetFile deleteTarget,
        int batchSize,
        CancellationToken ct)
    {
        int colCount = logical.Length;
        var defaults = new (bool HasDefault, object? Value)[colCount];
        for (int i = 0; i < colCount; i++)
        {
            if (logical[i].InitialDefault is { } initDef)
                defaults[i] = (true, NativeIcebergScan.ToArrowDefault(logical[i].Type, IcebergDefaultValues.Decode(logical[i].Type, initDef)));
        }

        using var stream = new FileStream(localPath, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024);
        var container = new AvroObjectContainer(stream, new IcebergManifestReadOptions { MaxRecords = Math.Max(1_000_000, dataFile.RecordCount + 1) });
        var enumerator = container.ReadAsync(ct).GetAsyncEnumerator(ct);
        var columns = new List<object?>[colCount];
        for (int i = 0; i < colCount; i++) columns[i] = new List<object?>(Math.Min(batchSize, 4096));
        var positions = deleteTarget.TrackRowPositions ? new List<long>(Math.Min(batchSize, 4096)) : null;
        long pos = 0;
        int bufferedRows = 0;

        try
        {
            while (enumerator.MoveNextAsync().AsTask().GetAwaiter().GetResult())
            {
                ct.ThrowIfCancellationRequested();
                var record = enumerator.Current;
                long currentPos = pos++;
                var taskDeletes = deleteTarget.TaskDeletes;
                if (taskDeletes is not null && taskDeletes.Contains(currentPos))
                    continue;

                for (int c = 0; c < colCount; c++)
                {
                    var field = logical[c];
                    object? val;
                    if (record.TryGet(field.Name, field.Id, out var raw))
                        val = ConvertAvroValue(field.Type, dataSchema.GetFieldByIndex(c).DataType, raw);
                    else if (defaults[c].HasDefault)
                        val = defaults[c].Value;
                    else if (field.Required)
                        throw new InvalidDataException($"Missing required Iceberg field '{field.Name}' in Avro data file.");
                    else
                        val = null;
                    columns[c].Add(val);
                }
                positions?.Add(currentPos);
                bufferedRows++;

                if (bufferedRows >= batchSize)
                {
                    var batch = FlushBatch(dataSchema, columns, bufferedRows, positions, deleteTarget);
                    bufferedRows = 0;
                    if (batch is not null) yield return batch;
                }
            }
        }
        finally
        {
            enumerator.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }

        if (pos != dataFile.RecordCount)
            throw new InvalidDataException($"Avro data file row count {pos} does not match manifest record_count {dataFile.RecordCount}.");

        if (bufferedRows > 0)
        {
            var batch = FlushBatch(dataSchema, columns, bufferedRows, positions, deleteTarget);
            if (batch is not null) yield return batch;
        }
    }

    private static RecordBatch? FlushBatch(Schema schema, List<object?>[] columns, int len, List<long>? positions, IcebergParquetFile deleteTarget)
    {
        if (len == 0) return null;
        var arrays = new IArrowArray[columns.Length];
        for (int c = 0; c < columns.Length; c++)
        {
            arrays[c] = ArrowValues.Build(schema.GetFieldByIndex(c).DataType, columns[c]);
            columns[c].Clear();
        }
        if (positions is not null)
        {
            deleteTarget.LastBatchPositions = positions.ToArray();
            positions.Clear();
        }
        return new RecordBatch(schema, arrays, len);
    }

    private static object? ConvertAvroValue(IcebergType icebergType, IArrowType arrowType, object? raw)
    {
        if (raw is null) return null;
        return (icebergType, arrowType) switch
        {
            (IcebergPrimitiveType { Name: "long" }, Int64Type) when raw is int i => (long)i,
            (IcebergPrimitiveType { Name: "double" }, DoubleType) when raw is float f => (double)f,
            (IcebergPrimitiveType { Precision: not null }, Decimal128Type) when raw is byte[] bigEndian =>
                (Int128)new BigInteger(bigEndian, isUnsigned: false, isBigEndian: true),
            (IcebergStructType st, StructType arrowStruct) when raw is AvroRecord sub =>
                ConvertStruct(st, arrowStruct, sub),
            (IcebergListType lt, ListType arrowList) when raw is IReadOnlyList<object?> list =>
                list.Select(item => ConvertAvroValue(lt.ElementType, arrowList.ValueDataType, item)).ToArray(),
            _ => raw
        };
    }

    private static object?[] ConvertStruct(IcebergStructType st, StructType arrowStruct, AvroRecord record)
    {
        var values = new object?[st.Fields.Count];
        for (int i = 0; i < st.Fields.Count; i++)
        {
            var f = st.Fields[i];
            values[i] = record.TryGet(f.Name, f.Id, out var raw)
                ? ConvertAvroValue(f.Type, arrowStruct.Fields[i].DataType, raw) : null;
        }
        return values;
    }
}
