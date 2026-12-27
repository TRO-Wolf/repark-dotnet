using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private readonly record struct SortKey(int Column, bool Descending, bool? NullsFirst = null)
    {
        // Preserve the existing two-argument constructor used by internal
        // reflection-based sort fixtures and default ordering callers.
        public SortKey(int column, bool descending) : this(column, descending, null) { }
    }

    private static SortKey ReadSortKey(Schema schema, JsonElement key)
    {
        bool? nullsFirst = null;
        if (key.TryGetProperty("nullsFirst", out var placement))
        {
            if (placement.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                throw new ArgumentException("Sort nullsFirst must be a boolean.");
            nullsFirst = placement.GetBoolean();
        }
        int column = Resolve(schema, RequiredText(key.GetProperty("column")));
        if (!ArrowValues.IsKeySupported(schema[column].DataType))
            throw new NotSupportedException("List/map sort keys are not supported.");
        return new(column,
            key.TryGetProperty("descending", out var descending) && descending.GetBoolean(), nullsFirst);
    }

    private static SortKey[] SortKeys(JsonElement node, Schema schema)
    {
        var keys = node.GetProperty("keys").EnumerateArray().Select(key => ReadSortKey(schema, key)).ToArray();
        if (keys.Length == 0)
            throw new ArgumentException("A sort requires at least one key.");
        return keys;
    }

    internal static Relation Sort(JsonElement node, Relation input, EngineOptions options)
        => SortOrdered(input, SortKeys(node, input.Schema), options);

    private static Relation Sort(Relation input, SortKey[] keys, EngineOptions options)
    {
        if (keys.Any(key => !ArrowValues.IsKeySupported(input.Schema[key.Column].DataType)))
            throw new NotSupportedException("List/map sort keys are not supported.");
        return SortOrdered(input, keys, options);
    }

    private static Relation SortOrdered(Relation input, SortKey[] keys, EngineOptions options)
    {
        // Tied keys need no ordinal only when both keys cover the entire row.
        // Make the budget decision inside enumeration, under the query account.
        if (CoversIntegerPair(input.Schema, keys))
            return new Relation(input.Schema, ct =>
            {
                if (!HasPairSortBudget(options))
                    return options.SpillDirectory is null ? Read(ct) : ExternalSort(input, keys, options, ct);
                var sort = new IntegerPairSort(input, keys[0].Column, options, ct)
                {
                    Order = NaturalOrder(keys) ? IntegerPairSort.PairOrder.Natural
                        : new IntegerPairSort.PairOrder(keys[0], keys[1])
                };
                return sort.Read();
            });
        if (options.SpillDirectory is not null)
            return new Relation(input.Schema, ct => ExternalSort(input, keys, options, ct));
        if (CanSortIntegerDecimal(input.Schema, keys))
            return new Relation(input.Schema, ct => SortIntegerDecimal(input, keys, options, ct));
        return new Relation(input.Schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Sort");
            var ownership = new RetainedSize.BatchTracker();
            var batches = new List<RecordBatch>();
            var indexedRows = new List<(int Batch, int Row, int Ordinal)>();
            try
            {
                foreach (var batch in input.Read(ct))
                {
                    if (batch.Length == 0)
                    {
                        batch.Dispose();
                        continue;
                    }
                    int batchIndex = batches.Count;
                    batches.Add(batch);
                    GuardState("Sort", (long)indexedRows.Count + batch.Length, options);
                    memory.Reserve(checked(ownership.Add(batch) + 32L * batch.Length));
                    int baseOrdinal = indexedRows.Count;
                    if (indexedRows.Capacity < baseOrdinal + batch.Length)
                        indexedRows.EnsureCapacity(baseOrdinal + batch.Length);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0)
                            ct.ThrowIfCancellationRequested();
                        indexedRows.Add((batchIndex, i, baseOrdinal + i));
                    }
                }

                try
                {
                    var rows = CollectionsMarshal.AsSpan(indexedRows);
                    if (batches.Count == 1 && keys.All(k => batches[0].Column(k.Column) is
                        Int32Array { NullCount: 0 } or Int64Array { NullCount: 0 } or StringArray { NullCount: 0 }))
                        SortSingleBatch(rows, batches[0], keys, ct);
                    else
                        SortGeneral(rows, batches, keys, ct);
                }
                catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
                {
                    throw new OperationCanceledException(ct);
                }

                int start = 0;
                while (start < indexedRows.Count)
                {
                    ct.ThrowIfCancellationRequested();
                    int count = Math.Min(options.BatchSize, indexedRows.Count - start);
                    yield return GatherSortedBatch(input.Schema, batches, indexedRows, start, count, ct);
                    start += count;
                }
            }
            finally
            {
                foreach (var batch in batches)
                    batch.Dispose();
            }
        }
    }

    // A single non-null batch needs neither batch lookups nor per-comparison
    // validity probes. Read UTF-8 slices directly and keep source order for ties.
    private static void SortSingleBatch(Span<(int Batch, int Row, int Ordinal)> rows,
        RecordBatch batch, SortKey[] keys, CancellationToken ct)
    {
        var columns = System.Array.ConvertAll(keys, k => batch.Column(k.Column));
        int comparisons = 0;
        rows.Sort((a, b) =>
        {
            if ((++comparisons & 2047) == 0) ct.ThrowIfCancellationRequested();
            for (int k = 0; k < keys.Length; k++)
            {
                int order;
                if (columns[k] is Int64Array longs)
                {
                    var values = longs.Values;
                    order = values[a.Row].CompareTo(values[b.Row]);
                }
                else if (columns[k] is Int32Array ints)
                {
                    var values = ints.Values;
                    order = values[a.Row].CompareTo(values[b.Row]);
                }
                else
                {
                    var strings = (StringArray)columns[k];
                    var offsets = strings.ValueOffsets;
                    var data = strings.ValueBuffer.Span;
                    order = data[offsets[a.Row]..offsets[a.Row + 1]]
                        .SequenceCompareTo(data[offsets[b.Row]..offsets[b.Row + 1]]);
                }
                if (order != 0) return keys[k].Descending ? -Math.Sign(order) : order;
            }
            return a.Ordinal.CompareTo(b.Ordinal);
        });
    }

    private static void SortGeneral(Span<(int Batch, int Row, int Ordinal)> rows,
        List<RecordBatch> batches, SortKey[] keys, CancellationToken ct)
    {
        int comparisons = 0;
        var keyArrays = new IArrowArray[keys.Length][];
        for (int k = 0; k < keys.Length; k++)
        {
            ct.ThrowIfCancellationRequested();
            int colIdx = keys[k].Column;
            var arr = new IArrowArray[batches.Count];
            for (int b = 0; b < batches.Count; b++) arr[b] = batches[b].Column(colIdx);
            keyArrays[k] = arr;
        }

        rows.Sort((a, b) =>
        {
            if ((++comparisons & 2047) == 0)
                ct.ThrowIfCancellationRequested();
            for (int k = 0; k < keys.Length; k++)
            {
                int order = CompareColumnDirect(keyArrays[k][a.Batch], a.Row, keyArrays[k][b.Batch], b.Row, keys[k]);
                if (order != 0) return order;
            }
            return a.Ordinal.CompareTo(b.Ordinal);
        });
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int CompareColumnDirect(IArrowArray left, int leftRow, IArrowArray right, int rightRow, SortKey key)
    {
        bool leftNull = left.NullCount != 0 && left.IsNull(leftRow);
        bool rightNull = right.NullCount != 0 && right.IsNull(rightRow);
        if (leftNull || rightNull)
            return CompareSortNulls(leftNull, rightNull, key);
        int order = left switch
        {
            Int32Array ints => ints.Values[leftRow].CompareTo(((Int32Array)right).Values[rightRow]),
            Int64Array longs => longs.Values[leftRow].CompareTo(((Int64Array)right).Values[rightRow]),
            TimestampArray ts => ts.Values[leftRow].CompareTo(((TimestampArray)right).Values[rightRow]),
            Date32Array d => d.Values[leftRow].CompareTo(((Date32Array)right).Values[rightRow]),
            StringArray strings => strings.GetBytes(leftRow).SequenceCompareTo(((StringArray)right).GetBytes(rightRow)),
            BinaryArray bytes => bytes.GetBytes(leftRow).SequenceCompareTo(((BinaryArray)right).GetBytes(rightRow)),
            FloatArray floats => ArrowValues.CompareDouble(floats.Values[leftRow], ((FloatArray)right).Values[rightRow]),
            DoubleArray doubles => ArrowValues.CompareDouble(doubles.Values[leftRow], ((DoubleArray)right).Values[rightRow]),
            Decimal128Array decimals => DecimalMath.Read(decimals, leftRow)!.Value.CompareTo(
                DecimalMath.Read((Decimal128Array)right, rightRow)!.Value),
            StructArray structure => CompareStructArrays(structure, leftRow, (StructArray)right, rightRow),
            _ => ArrowValues.Compare(ArrowValues.Get(left, leftRow)!, ArrowValues.Get(right, rightRow)!)
        };
        return key.Descending ? -Math.Sign(order) : order;
    }

    private static RecordBatch GatherSortedBatch(Schema schema, List<RecordBatch> batches,
        List<(int Batch, int Row, int Ordinal)> indexedRows, int start, int count, CancellationToken ct)
    {
        if (batches.Count == 1)
        {
            var slice = CollectionsMarshal.AsSpan(indexedRows).Slice(start, count);
            int[] idx = ArrayPool<int>.Shared.Rent(count);
            try
            {
                for (int i = 0; i < count; i++)
                {
                    if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                    idx[i] = slice[i].Row;
                }
                var single = batches[0];
                return BatchViews.Build(schema, count,
                    col => ArrowValues.Gather(single.Column(col), idx.AsSpan(0, count), ct));
            }
            finally { ArrayPool<int>.Shared.Return(idx); }
        }
        return BatchViews.Build(schema, count,
            col => GatherMultiBatchColumn(schema[col].DataType, batches, col,
                CollectionsMarshal.AsSpan(indexedRows).Slice(start, count), ct));
    }

    private static IArrowArray GatherMultiBatchColumn(IArrowType type, List<RecordBatch> batches, int col,
        ReadOnlySpan<(int Batch, int Row, int Ordinal)> slice, CancellationToken ct)
    {
        var cols = new IArrowArray[batches.Count];
        bool anyNulls = false;
        for (int b = 0; b < batches.Count; b++)
        {
            if ((b & 1023) == 0) ct.ThrowIfCancellationRequested();
            cols[b] = batches[b].Column(col);
            if (cols[b].NullCount != 0) anyNulls = true;
        }
        return type switch
        {
            Int32Type => GatherMultiFixed<int>(cols, slice, anyNulls, ct, static (v, m, n, nl) => new Int32Array(v, m, n, nl, 0)),
            Int64Type => GatherMultiFixed<long>(cols, slice, anyNulls, ct, static (v, m, n, nl) => new Int64Array(v, m, n, nl, 0)),
            FloatType => GatherMultiFixed<float>(cols, slice, anyNulls, ct, static (v, m, n, nl) => new FloatArray(v, m, n, nl, 0)),
            DoubleType => GatherMultiFixed<double>(cols, slice, anyNulls, ct, static (v, m, n, nl) => new DoubleArray(v, m, n, nl, 0)),
            Date32Type => GatherMultiFixed<int>(cols, slice, anyNulls, ct, static (v, m, n, nl) => new Date32Array(v, m, n, nl, 0)),
            TimestampType ts => GatherMultiFixed<long>(cols, slice, anyNulls, ct, (v, m, n, nl) => new TimestampArray(ts, v, m, n, nl, 0)),
            Time64Type tm => GatherMultiFixed<long>(cols, slice, anyNulls, ct, (v, m, n, nl) => new Time64Array(tm, v, m, n, nl, 0)),
            Decimal128Type dec => GatherMultiDecimal(dec, cols, slice, anyNulls, ct),
            BooleanType => GatherMultiBoolean(cols, slice, anyNulls, ct),
            StringType or BinaryType => GatherMultiVariable(type, cols, slice, anyNulls, ct),
            _ => ArrowValues.Build(type, GatherFallbackValues(cols, slice, ct))
        };
    }

    private static object?[] GatherFallbackValues(IArrowArray[] cols, ReadOnlySpan<(int Batch, int Row, int Ordinal)> slice,
        CancellationToken ct)
    {
        var vals = new object?[slice.Length];
        for (int i = 0; i < slice.Length; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            vals[i] = StructColumns.ReadPayload(cols[slice[i].Batch], slice[i].Row);
        }
        return vals;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static IArrowArray GatherMultiFixed<T>(IArrowArray[] cols, ReadOnlySpan<(int Batch, int Row, int Ordinal)> slice,
        bool anyNulls, CancellationToken ct, Func<ArrowBuffer, ArrowBuffer, int, int, IArrowArray> factory)
        where T : unmanaged, IEquatable<T>
    {
        int count = slice.Length;
        byte[] dataBytes = new byte[checked(count * Unsafe.SizeOf<T>())];
        var dst = MemoryMarshal.Cast<byte, T>(dataBytes.AsSpan());
        byte[]? validity = anyNulls ? new byte[(count + 7) >> 3] : null;
        int nulls = 0;
        var typed = new PrimitiveArray<T>[cols.Length];
        for (int b = 0; b < cols.Length; b++) typed[b] = (PrimitiveArray<T>)cols[b];
        if (!anyNulls)
        {
            for (int i = 0; i < count; i++)
            {
                if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                var (b, r, _) = slice[i];
                dst[i] = typed[b].Values[r];
            }
        }
        else
        {
            for (int i = 0; i < count; i++)
            {
                if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                var (b, r, _) = slice[i];
                var arr = typed[b];
                if (arr.NullCount != 0 && arr.IsNull(r)) { nulls++; continue; }
                validity![i >> 3] |= (byte)(1 << (i & 7));
                dst[i] = arr.Values[r];
            }
        }
        return factory(new ArrowBuffer(dataBytes), nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), count, nulls);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static IArrowArray GatherMultiDecimal(Decimal128Type dec, IArrowArray[] cols,
        ReadOnlySpan<(int Batch, int Row, int Ordinal)> slice, bool anyNulls, CancellationToken ct)
    {
        int count = slice.Length;
        byte[] dataBytes = new byte[checked(count * 16)];
        var dst = MemoryMarshal.Cast<byte, Int128>(dataBytes.AsSpan());
        byte[]? validity = anyNulls ? new byte[(count + 7) >> 3] : null;
        int nulls = 0;
        var typed = new Decimal128Array[cols.Length];
        for (int b = 0; b < cols.Length; b++) typed[b] = (Decimal128Array)cols[b];
        for (int i = 0; i < count; i++)
        {
            if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
            var (b, r, _) = slice[i];
            var arr = typed[b];
            if (anyNulls && arr.NullCount != 0 && arr.IsNull(r)) { nulls++; continue; }
            if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
            dst[i] = MemoryMarshal.Cast<byte, Int128>(arr.Data.Buffers[1].Span.Slice(arr.Offset * 16, arr.Length * 16))[r];
        }
        return new Decimal128Array(new ArrayData(dec, count, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(dataBytes)]));
    }

    private static IArrowArray GatherMultiBoolean(IArrowArray[] cols, ReadOnlySpan<(int Batch, int Row, int Ordinal)> slice,
        bool anyNulls, CancellationToken ct)
    {
        int count = slice.Length;
        int byteLen = (count + 7) >> 3;
        byte[] values = new byte[byteLen];
        byte[]? validity = anyNulls ? new byte[byteLen] : null;
        int nulls = 0;
        var typed = new BooleanArray[cols.Length];
        for (int b = 0; b < cols.Length; b++) typed[b] = (BooleanArray)cols[b];
        for (int i = 0; i < count; i++)
        {
            if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
            var (b, r, _) = slice[i];
            var arr = typed[b];
            byte mask = (byte)(1 << (i & 7));
            if (anyNulls && arr.NullCount != 0 && arr.IsNull(r)) { nulls++; continue; }
            if (validity is not null) validity[i >> 3] |= mask;
            if (BitUtility.GetBit(arr.Data.Buffers[1].Span, arr.Offset + r)) values[i >> 3] |= mask;
        }
        return new BooleanArray(new ArrayData(BooleanType.Default, count, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(values)]));
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static IArrowArray GatherMultiVariable(IArrowType type, IArrowArray[] cols,
        ReadOnlySpan<(int Batch, int Row, int Ordinal)> slice, bool anyNulls, CancellationToken ct)
    {
        int count = slice.Length;
        var typed = new BinaryArray[cols.Length];
        for (int b = 0; b < cols.Length; b++) typed[b] = (BinaryArray)cols[b];
        byte[] offsetsBuf = new byte[checked((count + 1) * sizeof(int))];
        var offsets = MemoryMarshal.Cast<byte, int>(offsetsBuf.AsSpan());
        byte[]? validity = anyNulls ? new byte[(count + 7) >> 3] : null;
        int size = 0, nulls = 0;
        for (int i = 0; i < count; i++)
        {
            if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
            var (b, r, _) = slice[i];
            var arr = typed[b];
            if (anyNulls && arr.NullCount != 0 && arr.IsNull(r)) nulls++;
            else
            {
                if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                var srcOff = arr.ValueOffsets;
                size = checked(size + (srcOff[r + 1] - srcOff[r]));
            }
            offsets[i + 1] = size;
        }
        byte[] bytes = new byte[size];
        for (int i = 0; i < count; i++)
        {
            if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
            int first = offsets[i];
            int len = offsets[i + 1] - first;
            if (len != 0)
            {
                var (b, r, _) = slice[i];
                typed[b].GetBytes(r).CopyTo(bytes.AsSpan(first, len));
            }
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(type, count, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(offsetsBuf), new ArrowBuffer(bytes)]));
    }

    private static int CompareRows(RowRef a, RowRef b, SortKey[] keys)
    {
        foreach (var key in keys)
        {
            int order = CompareColumn(a, b, key);
            if (order != 0)
                return order;
        }
        return 0;
    }

    private static int CompareSortNulls(bool leftNull, bool rightNull, SortKey key) =>
        leftNull == rightNull ? 0 : leftNull == (key.NullsFirst ?? !key.Descending) ? -1 : 1;

    private static int CompareSortValues(object? left, object? right, SortKey key)
    {
        if (left is null || right is null) return CompareSortNulls(left is null, right is null, key);
        int order = left is long a && right is long b ? a.CompareTo(b)
            : left is string x && right is string y ? ArrowValues.CompareUtf8(x, y)
            : left is int i && right is int j ? i.CompareTo(j)
            : ArrowValues.Compare(left, right);
        return key.Descending ? -Math.Sign(order) : order;
    }

    // Compare Arrow buffers directly on the hot sort path. Null placement is
    // independent of direction; ascending nonnull values place NaN after infinity.
    private static int CompareColumn(RowRef a, RowRef b, SortKey key)
    {
        int column = key.Column;
        var left = a.Batch.Column(column);
        var right = b.Batch.Column(column);
        bool leftNull = left.IsNull(a.Index), rightNull = right.IsNull(b.Index);
        if (leftNull || rightNull)
            return CompareSortNulls(leftNull, rightNull, key);
        int order = left switch
        {
            Int32Array ints => ints.Values[a.Index].CompareTo(((Int32Array)right).Values[b.Index]),
            Int64Array longs => longs.Values[a.Index].CompareTo(((Int64Array)right).Values[b.Index]),
            StringArray strings => strings.GetBytes(a.Index).SequenceCompareTo(((StringArray)right).GetBytes(b.Index)),
            BinaryArray bytes => bytes.GetBytes(a.Index).SequenceCompareTo(((BinaryArray)right).GetBytes(b.Index)),
            FloatArray floats => ArrowValues.CompareDouble(floats.Values[a.Index], ((FloatArray)right).Values[b.Index]),
            DoubleArray doubles => ArrowValues.CompareDouble(doubles.Values[a.Index], ((DoubleArray)right).Values[b.Index]),
            Decimal128Array decimals => DecimalMath.Read(decimals, a.Index)!.Value.CompareTo(
                DecimalMath.Read((Decimal128Array)right, b.Index)!.Value),
            StructArray structure => CompareStructArrays(structure, a.Index, (StructArray)right, b.Index),
            _ => ArrowValues.Compare(a.Get(column)!, b.Get(column)!)
        };
        return key.Descending ? -Math.Sign(order) : order;
    }

    private static int CompareStructArrays(StructArray left, int leftRow, StructArray right, int rightRow)
    {
        int count = left.Fields.Count;
        for (int i = 0; i < count; i++)
        {
            var lf = left.Fields[i];
            var rf = right.Fields[i];
            bool ln = lf.IsNull(leftRow), rn = rf.IsNull(rightRow);
            if (ln && rn) continue;
            if (ln) return -1;
            if (rn) return 1;
            int order = lf switch
            {
                Int32Array ints => ints.Values[leftRow].CompareTo(((Int32Array)rf).Values[rightRow]),
                Int64Array longs => longs.Values[leftRow].CompareTo(((Int64Array)rf).Values[rightRow]),
                StringArray strings => strings.GetBytes(leftRow).SequenceCompareTo(((StringArray)rf).GetBytes(rightRow)),
                BinaryArray bytes => bytes.GetBytes(leftRow).SequenceCompareTo(((BinaryArray)rf).GetBytes(rightRow)),
                Decimal128Array decimals => DecimalMath.Read(decimals, leftRow)!.Value.CompareTo(
                    DecimalMath.Read((Decimal128Array)rf, rightRow)!.Value),
                FixedSizeBinaryArray fx => fx.GetBytes(leftRow).SequenceCompareTo(((FixedSizeBinaryArray)rf).GetBytes(rightRow)),
                DoubleArray doubles => ArrowValues.CompareDouble(doubles.Values[leftRow], ((DoubleArray)rf).Values[rightRow]),
                FloatArray floats => ArrowValues.CompareDouble(floats.Values[leftRow], ((FloatArray)rf).Values[rightRow]),
                StructArray nested => CompareStructArrays(nested, leftRow, (StructArray)rf, rightRow),
                _ => ArrowValues.Compare(ArrowValues.Get(lf, leftRow)!, ArrowValues.Get(rf, rightRow)!)
            };
            if (order != 0) return order;
        }
        return 0;
    }

}
