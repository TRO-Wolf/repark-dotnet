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
        if (new FileInfo(localPath).Length != dataFile.FileSizeInBytes)
            throw new InvalidDataException("Avro data file size differs from the manifest.");

        int colCount = logical.Length;
        var defaults = new (bool HasDefault, object? Value)[colCount];
        for (int i = 0; i < colCount; i++)
        {
            if (logical[i].InitialDefault is { } initDef)
                defaults[i] = (true, NativeIcebergScan.ToArrowDefault(
                    logical[i].Type, IcebergDefaultValues.Decode(logical[i].Type, initDef), dataSchema.GetFieldByIndex(i).DataType));
        }

        long maxRecords = dataFile.RecordCount >= long.MaxValue ? long.MaxValue : Math.Max(1_000_000L, dataFile.RecordCount + 1);
        using var stream = new FileStream(localPath, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024);
        var container = new AvroObjectContainer(stream, new IcebergManifestReadOptions { MaxRecords = maxRecords });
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
                    {
                        val = ConvertAvroValue(field.Type, dataSchema.GetFieldByIndex(c).DataType, raw);
                        if (val is null && field.Required)
                            throw new InvalidDataException($"Null value for required Iceberg field '{field.Name}' in Avro data file.");
                    }
                    else if (defaults[c].HasDefault)
                    {
                        val = defaults[c].Value;
                        if (val is null && field.Required)
                            throw new InvalidDataException($"Null default for required Iceberg field '{field.Name}' in Avro data file.");
                    }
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
        int built = 0;
        try
        {
            for (int c = 0; c < columns.Length; c++)
            {
                arrays[c] = ArrowValues.Build(schema.GetFieldByIndex(c).DataType, columns[c]);
                built++;
                columns[c].Clear();
            }
            if (positions is not null)
            {
                deleteTarget.LastBatchPositions = positions.ToArray();
                positions.Clear();
            }
            return new RecordBatch(schema, arrays, len);
        }
        catch
        {
            for (int i = 0; i < built; i++) arrays[i].Dispose();
            throw;
        }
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
                ConvertList(lt, arrowList, list),
            (IcebergMapType mt, MapType arrowMap) =>
                ConvertMap(mt, arrowMap, raw),
            _ => raw
        };
    }

    private static object?[] ConvertList(IcebergListType lt, ListType arrowList, IReadOnlyList<object?> list)
    {
        var values = new object?[list.Count];
        for (int i = 0; i < list.Count; i++)
        {
            var converted = ConvertAvroValue(lt.ElementType, arrowList.ValueDataType, list[i]);
            if (converted is null && lt.ElementRequired)
                throw new InvalidDataException("Null element in required Iceberg list in Avro data file.");
            values[i] = converted;
        }
        return values;
    }

    private static object?[] ConvertMap(IcebergMapType mt, MapType arrowMap, object raw)
    {
        if (raw is IReadOnlyDictionary<string, object?> dict)
        {
            var entries = new object?[dict.Count];
            int idx = 0;
            foreach (var (k, v) in dict)
            {
                var key = ConvertAvroValue(mt.KeyType, arrowMap.KeyField.DataType, k)
                    ?? throw new InvalidDataException("Null map key in Avro data file.");
                var val = ConvertAvroValue(mt.ValueType, arrowMap.ValueField.DataType, v);
                if (val is null && mt.ValueRequired)
                    throw new InvalidDataException("Null value for required Iceberg map value in Avro data file.");
                entries[idx++] = new object?[] { key, val };
            }
            return entries;
        }
        if (raw is IReadOnlyList<object?> list)
        {
            var entries = new object?[list.Count];
            for (int i = 0; i < list.Count; i++)
            {
                if (list[i] is not AvroRecord pair)
                    throw new InvalidDataException("Invalid Iceberg map entry record in Avro data file.");
                if (!pair.TryGet("key", mt.KeyId, out var rawKey))
                    throw new InvalidDataException("Missing key in Iceberg map entry in Avro data file.");
                var key = ConvertAvroValue(mt.KeyType, arrowMap.KeyField.DataType, rawKey)
                    ?? throw new InvalidDataException("Null key in Iceberg map entry in Avro data file.");
                object? val = pair.TryGet("value", mt.ValueId, out var rawVal)
                    ? ConvertAvroValue(mt.ValueType, arrowMap.ValueField.DataType, rawVal)
                    : null;
                if (val is null && mt.ValueRequired)
                    throw new InvalidDataException("Missing or null value for required Iceberg map value in Avro data file.");
                entries[i] = new object?[] { key, val };
            }
            return entries;
        }
        throw new InvalidDataException("Invalid Avro map representation.");
    }

    private static object?[] ConvertStruct(IcebergStructType st, StructType arrowStruct, AvroRecord record)
    {
        var byName = st.Fields.ToDictionary(f => f.Name, StringComparer.Ordinal);
        var values = new object?[arrowStruct.Fields.Count];
        for (int i = 0; i < arrowStruct.Fields.Count; i++)
        {
            var arrowField = arrowStruct.Fields[i];
            if (!byName.TryGetValue(arrowField.Name, out var f))
                throw new InvalidDataException($"Unknown projected Iceberg struct field '{arrowField.Name}'.");
            object? val;
            if (record.TryGet(f.Name, f.Id, out var raw))
            {
                val = ConvertAvroValue(f.Type, arrowField.DataType, raw);
                if (val is null && f.Required)
                    throw new InvalidDataException($"Null value for required Iceberg struct field '{f.Name}' in Avro data file.");
            }
            else if (f.InitialDefault is { } initDef)
            {
                val = NativeIcebergScan.ToArrowDefault(f.Type, IcebergDefaultValues.Decode(f.Type, initDef), arrowField.DataType);
                if (val is null && f.Required)
                    throw new InvalidDataException($"Null default for required Iceberg struct field '{f.Name}' in Avro data file.");
            }
            else if (f.Required)
                throw new InvalidDataException($"Missing required Iceberg struct field '{f.Name}' in Avro data file.");
            else
                val = null;
            values[i] = val;
        }
        return values;
    }
}
