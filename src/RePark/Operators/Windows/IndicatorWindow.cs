using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using RePark.Ta;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed record IndicatorSpec(
        TaFunctionDef Def,
        int[] InputColumns,
        double[] Parameters,
        Field OutputField,
        string Name);

    private static IndicatorSpec BindIndicator(JsonElement spec, Schema original, string outputName)
    {
        string indicatorName = RequiredText(spec.GetProperty("indicator"));
        if (!TaRegistry.TryGet(indicatorName, out var def))
            throw new ArgumentException($"Unknown TA-Lib indicator '{indicatorName}'.");
        if (!spec.TryGetProperty("columns", out var colsEl) || colsEl.ValueKind != JsonValueKind.Array)
            throw new ArgumentException($"TA-Lib indicator '{def.Name}' requires a 'columns' array.");
        var colNames = colsEl.EnumerateArray().Select(RequiredText).ToArray();
        if (colNames.Length != def.InputNames.Length)
            throw new ArgumentException(
                $"TA-Lib indicator '{def.Name}' expects {def.InputNames.Length} input column(s) ({string.Join(", ", def.InputNames)}), got {colNames.Length}.");

        var inputColumns = new int[colNames.Length];
        for (int i = 0; i < colNames.Length; i++)
        {
            int idx = Resolve(original, colNames[i]);
            var t = original[idx].DataType;
            if (t is not (DoubleType or FloatType or Int64Type or Int32Type or Int16Type or Int8Type or Decimal128Type))
                throw new ArgumentException(
                    $"TA-Lib indicator '{def.Name}' input '{colNames[i]}' must be numeric, got '{t.Name}'.");
            inputColumns[i] = idx;
        }

        double?[] suppliedParams = [];
        if (spec.TryGetProperty("params", out var paramsEl) && paramsEl.ValueKind == JsonValueKind.Array)
        {
            int count = paramsEl.GetArrayLength();
            suppliedParams = new double?[count];
            int idx = 0;
            foreach (var p in paramsEl.EnumerateArray())
            {
                suppliedParams[idx] = p.ValueKind switch
                {
                    JsonValueKind.Number => p.GetDouble(),
                    JsonValueKind.Null => null,
                    JsonValueKind.String when idx < def.Parameters.Length
                        && def.Parameters[idx].Kind == TaParamKind.MAType
                        && ParseMaTypeName(p.GetString(), out var ma) => (double)(int)ma,
                    _ => throw new ArgumentException($"Invalid parameter value for TA-Lib indicator '{def.Name}'.")
                };
                idx++;
            }
        }
        double[] resolvedParams = TaRegistry.ResolveParameters(def, suppliedParams);

        Field outputField = BuildIndicatorOutputField(def, outputName);
        return new IndicatorSpec(def, inputColumns, resolvedParams, outputField, outputName);
    }

    private static bool ParseMaTypeName(string? text, out MAType ma)
    {
        ma = default;
        if (string.IsNullOrWhiteSpace(text)) return false;
        string trimmed = text.Trim();
        if (!char.IsAsciiLetter(trimmed[0]) || trimmed.Contains(',')) return false;
        if (int.TryParse(trimmed, System.Globalization.NumberStyles.Integer,
                System.Globalization.CultureInfo.InvariantCulture, out _))
            return false;
        return Enum.TryParse(trimmed, ignoreCase: true, out ma) && Enum.IsDefined(ma);
    }

    private static Field BuildIndicatorOutputField(TaFunctionDef def, string name)
    {
        if (!def.IsMultiOutput)
        {
            var o = def.Outputs[0];
            return o.Kind switch
            {
                TaOutputKind.Double => new Field(name, DoubleType.Default, true),
                TaOutputKind.Int32Nullable => new Field(name, Int32Type.Default, true),
                TaOutputKind.Int32Signal => new Field(name, Int32Type.Default, false),
                _ => throw new NotSupportedException($"Unsupported TA output kind '{o.Kind}'.")
            };
        }
        var childFields = def.Outputs.Select(o => o.Kind switch
        {
            TaOutputKind.Double => new Field(o.Name, DoubleType.Default, true),
            TaOutputKind.Int32Nullable => new Field(o.Name, Int32Type.Default, true),
            TaOutputKind.Int32Signal => new Field(o.Name, Int32Type.Default, false),
            _ => throw new NotSupportedException($"Unsupported TA output kind '{o.Kind}'.")
        }).ToList();
        return new Field(name, new StructType(childFields), false);
    }

    private static Relation IndicatorWindow(Relation input, WindowGroup group, EngineOptions options, bool alreadySorted)
    {
        bool needsSort = !alreadySorted && (group.Partition.Length > 0 || group.Order.Length > 0);
        var partitionOrder = group.Partition.Select(i => new SortKey(i, false)).ToArray();
        var sorted = needsSort ? Sort(input, [.. partitionOrder, .. group.Order], options) : input;
        var specs = group.Indicators.ToArray();
        var schema = new Schema(input.Schema.FieldsList.Concat(specs.Select(s => s.OutputField)), input.Schema.Metadata);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Indicator window");
            var storage = new RetainedSize.BatchTracker();
            var partitionBatches = new List<RecordBatch>();
            long partitionRows = 0;
            GroupKey currentPartition = default;
            try
            {
                foreach (var batch in sorted.Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    if (batch.Length == 0) continue;
                    int row = 0;
                    while (row < batch.Length)
                    {
                        token.ThrowIfCancellationRequested();
                        int runEnd = group.Partition.Length == 0 ? batch.Length : FindPartitionRunEnd(batch, row, partitionOrder, token);
                        bool startsNew = partitionRows > 0 && group.Partition.Length > 0 &&
                            (row > 0 || !GroupKey.Read(batch, 0, group.Partition).Equals(currentPartition));
                        if (startsNew)
                        {
                            foreach (var output in FlushIndicatorPartition(partitionBatches, checked((int)partitionRows), specs, schema, memory, options.ExecutionParallelism, token))
                                yield return output;
                            ResetPartition(partitionBatches, ref storage, ref partitionRows, memory);
                        }

                        var slice = owner.Slice(row, runEnd - row);
                        try
                        {
                            long nextRows = checked(partitionRows + slice.Length);
                            GuardState("Indicator window", nextRows, options);
                            long added = storage.Add(slice) + 16L;
                            if (partitionRows == 0 && group.Partition.Length > 0)
                            {
                                currentPartition = GroupKey.Read(slice, 0, group.Partition);
                                added += currentPartition.PayloadBytes;
                            }
                            memory.Reserve(added);
                            partitionBatches.Add(slice);
                            partitionRows = nextRows;
                        }
                        catch
                        {
                            slice.Dispose();
                            throw;
                        }
                        row = runEnd;
                    }
                }

                if (partitionRows > 0)
                {
                    foreach (var output in FlushIndicatorPartition(partitionBatches, checked((int)partitionRows), specs, schema, memory, options.ExecutionParallelism, token))
                        yield return output;
                    ResetPartition(partitionBatches, ref storage, ref partitionRows, memory);
                }
            }
            finally
            {
                foreach (var batch in partitionBatches) batch?.Dispose();
                partitionBatches.Clear();
            }
        }
    }

    // Zero-copy read-only double view over a contiguous little-endian Arrow
    // DoubleArray buffer so single-batch non-null partitions skip ArrayPool
    // renting and memory copying entirely. Lifetime is bounded by Compute().
    private sealed class ReadOnlyByteDoubleMemoryManager(ReadOnlyMemory<byte> source, int length) : MemoryManager<double>
    {
        public override Span<double> GetSpan()
        {
            var ro = MemoryMarshal.Cast<byte, double>(source.Span);
            return MemoryMarshal.CreateSpan(ref MemoryMarshal.GetReference(ro), length);
        }

        public override MemoryHandle Pin(int elementIndex = 0) =>
            throw new NotSupportedException("ReadOnlyByteDoubleMemoryManager does not support pinning.");

        public override void Unpin() { }
        protected override void Dispose(bool disposing) { }
    }

    private static IEnumerable<RecordBatch> FlushIndicatorPartition(
        List<RecordBatch> batches, int totalRows, IndicatorSpec[] specs, Schema schema,
        ResourceAccount memory, int executionParallelism, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();

        var uniqueCols = new Dictionary<int, ReadOnlyMemory<double>>();
        var rentedDoubles = new List<double[]>();
        var rentedInts = new List<int[]>();
        long rentedBytes = 0;
        var specOutputs = new (int BegIdx, double[][] Doubles, int[][] Ints)[specs.Length];

        try
        {
            foreach (var spec in specs)
            {
                foreach (int colIdx in spec.InputColumns)
                {
                    if (!uniqueCols.ContainsKey(colIdx))
                    {
                        if (BitConverter.IsLittleEndian && batches.Count == 1 &&
                            batches[0].Column(colIdx) is DoubleArray singleDa && singleDa.NullCount == 0)
                        {
                            var sliceMem = singleDa.Data.Buffers[1].Memory.Slice(
                                singleDa.Offset * sizeof(double), totalRows * sizeof(double));
                            uniqueCols[colIdx] = new ReadOnlyByteDoubleMemoryManager(sliceMem, totalRows).Memory;
                        }
                        else
                        {
                            long colBytes = (long)totalRows * sizeof(double);
                            memory.Reserve(colBytes);
                            rentedBytes += colBytes;
                            double[] buf = ArrayPool<double>.Shared.Rent(totalRows);
                            rentedDoubles.Add(buf);
                            ExtractDoubleColumn(batches, colIdx, buf.AsSpan(0, totalRows), token);
                            uniqueCols[colIdx] = buf.AsMemory(0, totalRows);
                        }
                    }
                }
            }

            var inputsPerSpec = new ReadOnlyMemory<double>[specs.Length][];
            var dOutsPerSpec = new Memory<double>[specs.Length][];
            var iOutsPerSpec = new Memory<int>[specs.Length][];
            var dArraysPerSpec = new double[specs.Length][][];
            var iArraysPerSpec = new int[specs.Length][][];

            for (int s = 0; s < specs.Length; s++)
            {
                token.ThrowIfCancellationRequested();
                var spec = specs[s];
                var def = spec.Def;
                var inputs = new ReadOnlyMemory<double>[spec.InputColumns.Length];
                for (int k = 0; k < inputs.Length; k++)
                    inputs[k] = uniqueCols[spec.InputColumns[k]];
                inputsPerSpec[s] = inputs;

                int dCount = def.Outputs.Count(o => o.Kind == TaOutputKind.Double);
                int iCount = def.Outputs.Length - dCount;
                var dArrays = new double[dCount][];
                var dOuts = new Memory<double>[dCount];
                var iArrays = new int[iCount][];
                var iOuts = new Memory<int>[iCount];
                for (int k = 0; k < dCount; k++)
                {
                    long outBytes = (long)totalRows * sizeof(double);
                    memory.Reserve(outBytes);
                    rentedBytes += outBytes;
                    double[] arr = ArrayPool<double>.Shared.Rent(totalRows);
                    rentedDoubles.Add(arr);
                    dArrays[k] = arr;
                    dOuts[k] = arr.AsMemory(0, totalRows);
                }
                for (int k = 0; k < iCount; k++)
                {
                    long outBytes = (long)totalRows * sizeof(int);
                    memory.Reserve(outBytes);
                    rentedBytes += outBytes;
                    int[] arr = ArrayPool<int>.Shared.Rent(totalRows);
                    rentedInts.Add(arr);
                    iArrays[k] = arr;
                    iOuts[k] = arr.AsMemory(0, totalRows);
                }

                dArraysPerSpec[s] = dArrays;
                dOutsPerSpec[s] = dOuts;
                iArraysPerSpec[s] = iArrays;
                iOutsPerSpec[s] = iOuts;
            }

            if (specs.Length > 1 && totalRows >= 2048 && executionParallelism > 1)
            {
                var parallelOptions = new ParallelOptions
                {
                    MaxDegreeOfParallelism = Math.Min(executionParallelism, specs.Length),
                    CancellationToken = token
                };
                Parallel.For(0, specs.Length, parallelOptions, s =>
                {
                    token.ThrowIfCancellationRequested();
                    int begIdx = specs[s].Def.Compute(inputsPerSpec[s], specs[s].Parameters, dOutsPerSpec[s], iOutsPerSpec[s]);
                    specOutputs[s] = (begIdx, dArraysPerSpec[s], iArraysPerSpec[s]);
                });
            }
            else
            {
                for (int s = 0; s < specs.Length; s++)
                {
                    token.ThrowIfCancellationRequested();
                    int begIdx = specs[s].Def.Compute(inputsPerSpec[s], specs[s].Parameters, dOutsPerSpec[s], iOutsPerSpec[s]);
                    specOutputs[s] = (begIdx, dArraysPerSpec[s], iArraysPerSpec[s]);
                }
            }

            int offset = 0;
            for (int b = 0; b < batches.Count; b++)
            {
                token.ThrowIfCancellationRequested();
                var batch = batches[b];
                using var owner = new BatchOwner(batch);
                batches[b] = null!;
                int len = batch.Length;
                int batchStart = offset;
                offset += len;

                yield return BatchViews.Build(schema, len, col =>
                {
                    if (col < batch.ColumnCount)
                        return ArrowArrayFactory.SliceShared(batch.Column(col), 0, len);
                    int s = col - batch.ColumnCount;
                    var (begIdx, dOuts, iOuts) = specOutputs[s];
                    return MaterializeIndicatorSlice(specs[s].Def, begIdx, dOuts, iOuts, batchStart, len);
                }, owner);
            }
        }
        finally
        {
            foreach (var buf in rentedDoubles)
                ArrayPool<double>.Shared.Return(buf);
            foreach (var buf in rentedInts)
                ArrayPool<int>.Shared.Return(buf);
            if (rentedBytes > 0) memory.Release(rentedBytes);
        }
    }

    private static void ExtractDoubleColumn(List<RecordBatch> batches, int colIdx, Span<double> dest, CancellationToken token)
    {
        int pos = 0;
        for (int b = 0; b < batches.Count; b++)
        {
            token.ThrowIfCancellationRequested();
            var arr = batches[b].Column(colIdx);
            int len = arr.Length;
            var slice = dest.Slice(pos, len);
            pos += len;

            bool hasNulls = arr.NullCount != 0 && !arr.Data.Buffers[0].IsEmpty;
            var bmp = hasNulls ? arr.Data.Buffers[0].Span : default;
            int arrOff = arr.Offset;

            switch (arr)
            {
                case DoubleArray da:
                    da.Values.CopyTo(slice);
                    if (hasNulls)
                        for (int i = 0; i < len; i++)
                            if (!BitUtility.GetBit(bmp, arrOff + i)) slice[i] = double.NaN;
                    break;
                case FloatArray fa:
                {
                    var v = fa.Values;
                    if (!hasNulls)
                        for (int i = 0; i < len; i++) slice[i] = v[i];
                    else
                        for (int i = 0; i < len; i++)
                            slice[i] = BitUtility.GetBit(bmp, arrOff + i) ? v[i] : double.NaN;
                    break;
                }
                case Int64Array la:
                {
                    var v = la.Values;
                    if (!hasNulls)
                        for (int i = 0; i < len; i++) slice[i] = v[i];
                    else
                        for (int i = 0; i < len; i++)
                            slice[i] = BitUtility.GetBit(bmp, arrOff + i) ? v[i] : double.NaN;
                    break;
                }
                case Int32Array ia:
                {
                    var v = ia.Values;
                    if (!hasNulls)
                        for (int i = 0; i < len; i++) slice[i] = v[i];
                    else
                        for (int i = 0; i < len; i++)
                            slice[i] = BitUtility.GetBit(bmp, arrOff + i) ? v[i] : double.NaN;
                    break;
                }
                case Int16Array sa:
                {
                    var v = sa.Values;
                    if (!hasNulls)
                        for (int i = 0; i < len; i++) slice[i] = v[i];
                    else
                        for (int i = 0; i < len; i++)
                            slice[i] = BitUtility.GetBit(bmp, arrOff + i) ? v[i] : double.NaN;
                    break;
                }
                case Int8Array ba:
                {
                    var v = ba.Values;
                    if (!hasNulls)
                        for (int i = 0; i < len; i++) slice[i] = v[i];
                    else
                        for (int i = 0; i < len; i++)
                            slice[i] = BitUtility.GetBit(bmp, arrOff + i) ? v[i] : double.NaN;
                    break;
                }
                case Decimal128Array dec:
                {
                    var decType = (Decimal128Type)dec.Data.DataType;
                    double scaleDiv = Math.Pow(10.0, decType.Scale);
                    for (int i = 0; i < len; i++)
                    {
                        var val = DecimalMath.Read(dec, i);
                        slice[i] = val.HasValue ? (double)val.Value / scaleDiv : double.NaN;
                    }
                    break;
                }
                default:
                    throw new NotSupportedException($"Unsupported numeric column type '{arr.Data.DataType.Name}' for TA-Lib.");
            }
        }
    }

    private static IArrowArray MaterializeIndicatorSlice(
        TaFunctionDef def, int begIdx, double[][] dOuts, int[][] iOuts, int start, int len)
    {
        if (!def.IsMultiOutput)
        {
            var o = def.Outputs[0];
            return o.Kind == TaOutputKind.Double
                ? BuildDoubleSlice(dOuts[0], begIdx, start, len)
                : BuildIntSlice(iOuts[0], begIdx, start, len, o.Kind == TaOutputKind.Int32Nullable);
        }
        int dIdx = 0, iIdx = 0;
        var fields = new List<Field>(def.Outputs.Length);
        var children = new List<IArrowArray>(def.Outputs.Length);
        foreach (var o in def.Outputs)
        {
            if (o.Kind == TaOutputKind.Double)
            {
                fields.Add(new Field(o.Name, DoubleType.Default, true));
                children.Add(BuildDoubleSlice(dOuts[dIdx++], begIdx, start, len));
            }
            else
            {
                bool nullable = o.Kind == TaOutputKind.Int32Nullable;
                fields.Add(new Field(o.Name, Int32Type.Default, nullable));
                children.Add(BuildIntSlice(iOuts[iIdx++], begIdx, start, len, nullable));
            }
        }
        return new StructArray(new StructType(fields), len, children, ArrowBuffer.Empty, 0);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static bool ContainsNaN(ReadOnlySpan<double> span)
    {
        int i = 0;
        if (Vector.IsHardwareAccelerated && span.Length >= Vector<double>.Count)
        {
            int width = Vector<double>.Count;
            ref double first = ref MemoryMarshal.GetReference(span);
            for (; i <= span.Length - width; i += width)
            {
                var v = Vector.LoadUnsafe(ref first, (nuint)i);
                if (!Vector.EqualsAll(v, v)) return true;
            }
        }
        for (; i < span.Length; i++)
            if (double.IsNaN(span[i])) return true;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static bool ContainsIntMin(ReadOnlySpan<int> span)
    {
        int i = 0;
        if (Vector.IsHardwareAccelerated && span.Length >= Vector<int>.Count)
        {
            int width = Vector<int>.Count;
            var sentinel = new Vector<int>(int.MinValue);
            ref int first = ref MemoryMarshal.GetReference(span);
            for (; i <= span.Length - width; i += width)
            {
                var v = Vector.LoadUnsafe(ref first, (nuint)i);
                if (Vector.EqualsAny(v, sentinel)) return true;
            }
        }
        for (; i < span.Length; i++)
            if (span[i] == int.MinValue) return true;
        return false;
    }

    private static void SetValidityRange(byte[] validity, int from, int to)
    {
        int i = from;
        while (i < to && (i & 7) != 0)
        {
            validity[i >> 3] |= (byte)(1 << (i & 7));
            i++;
        }
        int fullEnd = to & ~7;
        if (fullEnd > i)
        {
            validity.AsSpan(i >> 3, (fullEnd - i) >> 3).Fill(byte.MaxValue);
            i = fullEnd;
        }
        while (i < to)
        {
            validity[i >> 3] |= (byte)(1 << (i & 7));
            i++;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static DoubleArray BuildDoubleSlice(double[] values, int begIdx, int start, int len)
    {
        byte[] dataBytes = new byte[checked(len * sizeof(double))];
        var dst = MemoryMarshal.Cast<byte, double>(dataBytes.AsSpan());
        int leadNulls = start < begIdx ? Math.Min(len, begIdx - start) : 0;
        int tailLen = len - leadNulls;
        if (tailLen > 0)
            values.AsSpan(start + leadNulls, tailLen).CopyTo(dst.Slice(leadNulls, tailLen));

        if (leadNulls == 0 && !ContainsNaN(dst))
            return new DoubleArray(new ArrowBuffer(dataBytes), ArrowBuffer.Empty, len, 0, 0);

        byte[] validity = new byte[(len + 7) >> 3];
        if (tailLen == 0)
            return new DoubleArray(new ArrowBuffer(dataBytes), new ArrowBuffer(validity), len, len, 0);

        if (!ContainsNaN(dst.Slice(leadNulls, tailLen)))
        {
            SetValidityRange(validity, leadNulls, len);
            return new DoubleArray(new ArrowBuffer(dataBytes), new ArrowBuffer(validity), len, leadNulls, 0);
        }

        int nulls = leadNulls;
        for (int i = leadNulls; i < len; i++)
        {
            if (double.IsNaN(dst[i]))
            {
                dst[i] = 0.0;
                nulls++;
            }
            else
            {
                validity[i >> 3] |= (byte)(1 << (i & 7));
            }
        }
        return new DoubleArray(new ArrowBuffer(dataBytes), new ArrowBuffer(validity), len, nulls, 0);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Int32Array BuildIntSlice(int[] values, int begIdx, int start, int len, bool nullable)
    {
        byte[] dataBytes = new byte[checked(len * sizeof(int))];
        var dst = MemoryMarshal.Cast<byte, int>(dataBytes.AsSpan());
        if (!nullable)
        {
            values.AsSpan(start, len).CopyTo(dst);
            return new Int32Array(new ArrowBuffer(dataBytes), ArrowBuffer.Empty, len, 0, 0);
        }
        int leadNulls = start < begIdx ? Math.Min(len, begIdx - start) : 0;
        int tailLen = len - leadNulls;
        if (tailLen > 0)
            values.AsSpan(start + leadNulls, tailLen).CopyTo(dst.Slice(leadNulls, tailLen));

        if (leadNulls == 0 && !ContainsIntMin(dst))
            return new Int32Array(new ArrowBuffer(dataBytes), ArrowBuffer.Empty, len, 0, 0);

        byte[] validity = new byte[(len + 7) >> 3];
        if (tailLen == 0)
            return new Int32Array(new ArrowBuffer(dataBytes), new ArrowBuffer(validity), len, len, 0);

        if (!ContainsIntMin(dst.Slice(leadNulls, tailLen)))
        {
            SetValidityRange(validity, leadNulls, len);
            return new Int32Array(new ArrowBuffer(dataBytes), new ArrowBuffer(validity), len, leadNulls, 0);
        }

        int nulls = leadNulls;
        for (int i = leadNulls; i < len; i++)
        {
            if (dst[i] == int.MinValue)
            {
                dst[i] = 0;
                nulls++;
            }
            else
            {
                validity[i >> 3] |= (byte)(1 << (i & 7));
            }
        }
        return new Int32Array(new ArrowBuffer(dataBytes), new ArrowBuffer(validity), len, nulls, 0);
    }
}
