using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;

namespace RePark;

internal static class ArrowValues
{
    internal static bool IsSupported(IArrowType type) =>
        type is NullType or Int32Type or Int64Type or FloatType or DoubleType or BooleanType or StringType or BinaryType or Date32Type or TimestampType or FixedSizeBinaryType ||
        type is Time64Type { Unit: TimeUnit.Microsecond } ||
        type is Decimal128Type d && DecimalMath.Supported(d);

    internal static bool IsPayloadSupported(IArrowType type) => type switch
    {
        StructType structure => structure.Fields.Select(field => field.Name).Distinct(StringComparer.Ordinal).Count() == structure.Fields.Count &&
            structure.Fields.All(field => IsPayloadSupported(field.DataType)),
        ListType list => IsPayloadSupported(list.ValueDataType),
        MapType map => !map.KeyField.IsNullable && IsPayloadSupported(map.KeyField.DataType) && IsPayloadSupported(map.ValueField.DataType),
        _ => IsSupported(type)
    };

    internal static bool IsKeySupported(IArrowType type) => type switch
    {
        StructType structure => structure.Fields.Count > 0 &&
            structure.Fields.Select(field => field.Name).Distinct(StringComparer.Ordinal).Count() == structure.Fields.Count &&
            structure.Fields.All(field => IsKeySupported(field.DataType)),
        ListType or MapType or LargeListType or FixedSizeListType => false,
        _ => IsSupported(type)
    };

    internal static bool SameKeyType(IArrowType a, IArrowType b) => (a, b) switch
    {
        (StructType x, StructType y) => x.Fields.Count == y.Fields.Count &&
            x.Fields.Zip(y.Fields).All(pair => SameKeyType(pair.First.DataType, pair.Second.DataType)),
        _ => SameType(a, b)
    };

    internal static IArrowType MergeNullable(IArrowType a, IArrowType b) => (a, b) switch
    {
        (StructType x, StructType y) when x.Fields.Count == y.Fields.Count => new StructType(
            x.Fields.Zip(y.Fields).Select(pair => new Field(
                pair.First.Name,
                MergeNullable(pair.First.DataType, pair.Second.DataType),
                pair.First.IsNullable || pair.Second.IsNullable,
                pair.First.Metadata)).ToArray()),
        _ => a
    };

    internal static bool IsNested(IArrowType type) => type is StructType or ListType or MapType or LargeListType or FixedSizeListType;

    private static bool SameField(Field a, Field b) => a.Name == b.Name && a.IsNullable == b.IsNullable && SameType(a.DataType, b.DataType);

    internal static bool SameType(IArrowType a, IArrowType b) => (a, b) switch
    {
        (StructType x, StructType y) => x.Fields.Count == y.Fields.Count &&
            x.Fields.Zip(y.Fields).All(pair => SameField(pair.First, pair.Second)),
        (ListType x, ListType y) => SameField(x.ValueField, y.ValueField),
        (MapType x, MapType y) => x.KeySorted == y.KeySorted && SameField(x.KeyField, y.KeyField) && SameField(x.ValueField, y.ValueField),
        (LargeListType x, LargeListType y) => SameField(x.ValueField, y.ValueField),
        (FixedSizeListType x, FixedSizeListType y) => x.ListSize == y.ListSize && SameField(x.ValueField, y.ValueField),
        (Decimal128Type x, Decimal128Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
        (TimestampType x, TimestampType y) => x.Unit == y.Unit && (x.Timezone ?? "") == (y.Timezone ?? ""),
        (Time64Type x, Time64Type y) => x.Unit == y.Unit,
        (FixedSizeBinaryType x, FixedSizeBinaryType y) => x.ByteWidth == y.ByteWidth,
        _ => a.TypeId == b.TypeId
    };

    internal static object? Get(IArrowArray array, int index) => array switch
    {
        Int32Array a => a.GetValue(index),
        Int64Array a => a.GetValue(index),
        FloatArray a => a.GetValue(index),
        DoubleArray a => a.GetValue(index),
        BooleanArray a => a.GetValue(index),
        StringArray a => a.GetString(index),
        BinaryArray a => a.IsNull(index) ? null : a.GetBytes(index).ToArray(),
        Decimal128Array a => DecimalMath.Read(a, index),
        FixedSizeBinaryArray a => a.IsNull(index) ? null : a.GetBytes(index).ToArray(),
        Date32Array a => a.GetValue(index),
        Time64Array a => a.GetValue(index),
        TimestampArray a => a.GetValue(index),
        NullArray => null,
        _ => throw new NotSupportedException($"Unsupported Arrow type '{array.Data.DataType.Name}'.")
    };

    internal static IArrowArray Build(IArrowType type, IEnumerable<object?> values) => type switch
    {
        Int32Type => BuildNumbers<int, Int32Array, Int32Array.Builder>(new(), values),
        Int64Type => BuildNumbers<long, Int64Array, Int64Array.Builder>(new(), values),
        FloatType => BuildNumbers<float, FloatArray, FloatArray.Builder>(new(), values),
        DoubleType => BuildNumbers<double, DoubleArray, DoubleArray.Builder>(new(), values),
        BooleanType => BuildNumbers<bool, BooleanArray, BooleanArray.Builder>(new(), values),
        StringType => new StringArray.Builder().AppendRange(values.Cast<string>()).Build(),
        BinaryType => BuildBinary(values),
        Decimal128Type dec => BuildDecimals(dec, values),
        FixedSizeBinaryType fixedBin => BuildFixedSizeBinary(fixedBin, values),
        Date32Type => BuildNumbers<int, Date32Array, RawDateBuilder>(new(), values),
        Time64Type time => BuildNumbers<long, Time64Array, RawTime64Builder>(new(time), values),
        TimestampType time => BuildNumbers<long, TimestampArray, RawTimestampBuilder>(new(time), values),
        StructType structure => StructColumns.Build(structure, values),
        ListType or MapType => CollectionColumns.Build(type, values),
        NullType => new NullArray(values.Count()),
        _ => throw new NotSupportedException($"Unsupported Arrow type '{type.Name}'.")
    };

    private static BinaryArray BuildBinary(IEnumerable<object?> values)
    {
        var builder = new BinaryArray.Builder();
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull();
            else builder.Append((byte[])value);
        }
        return builder.Build();
    }

    private static FixedSizeBinaryArray BuildFixedSizeBinary(FixedSizeBinaryType type, IEnumerable<object?> values)
    {
        var items = values as IList<object?> ?? values.ToList();
        int length = items.Count;
        int width = type.ByteWidth;
        var bytes = new byte[checked(length * width)];
        byte[]? validity = null;
        int nulls = 0;
        for (int i = 0; i < length; i++)
        {
            if (items[i] is null)
            {
                if (validity is null)
                {
                    validity = new byte[(int)(((long)length + 7) / 8)];
                    for (int prev = 0; prev < i; prev++) validity[prev >> 3] |= (byte)(1 << (prev & 7));
                }
                nulls++;
            }
            else
            {
                byte[] raw = items[i] is Guid g && width == 16 ? g.ToByteArray(bigEndian: true) : (byte[])items[i]!;
                if (raw.Length != width)
                    throw new InvalidDataException($"FixedSizeBinary({width}) received {raw.Length} bytes.");
                raw.CopyTo(bytes.AsSpan(i * width, width));
                if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
            }
        }
        return new FixedSizeBinaryArray(new ArrayData(type, length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(bytes)]));
    }

    internal sealed class RawDateBuilder : PrimitiveArrayBuilder<int, Date32Array, RawDateBuilder>
    {
        protected override Date32Array Build(ArrowBuffer values, ArrowBuffer validity, int length, int nulls, int offset) =>
            new(values, validity, length, nulls, offset);
    }

    private sealed class RawTime64Builder(Time64Type type)
        : PrimitiveArrayBuilder<long, Time64Array, RawTime64Builder>
    {
        protected override Time64Array Build(ArrowBuffer values, ArrowBuffer validity, int length, int nulls, int offset) =>
            new(type, values, validity, length, nulls, offset);
    }

    // The high-level timestamp builder converts via DateTimeOffset and would truncate nanoseconds.
    private sealed class RawTimestampBuilder(TimestampType type)
        : PrimitiveArrayBuilder<long, TimestampArray, RawTimestampBuilder>
    {
        protected override TimestampArray Build(ArrowBuffer values, ArrowBuffer validity, int length, int nulls, int offset) =>
            new(type, values, validity, length, nulls, offset);
    }

    private static Decimal128Array BuildDecimals(Decimal128Type type, IEnumerable<object?> values)
    {
        var builder = new Decimal128Array.Builder(type);
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull();
            else DecimalMath.Append(builder, (Int128)value);
        }
        return builder.Build();
    }

    private static TArray BuildNumbers<T, TArray, TBuilder>(TBuilder builder, IEnumerable<object?> values)
        where T : struct
        where TArray : IArrowArray
        where TBuilder : IArrowArrayBuilder<T, TArray, TBuilder>
    {
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull();
            else builder.Append((T)value);
        }
        return builder.Build(null);
    }

    // Index -1 represents a missing lookup result. Gather writes null validity
    // and no payload bytes for those rows, including through nested children.
    internal static IArrowArray Gather(IArrowArray array, ReadOnlySpan<int> indices, CancellationToken token)
    {
        if (array is BinaryArray bytes)
            return GatherVariable(bytes, indices, token);

        return array switch
        {
            Int32Array a => GatherFixed<int>(a, indices, token, static (values, validity, length, nulls) =>
                new Int32Array(values, validity, length, nulls, 0)),
            Int64Array a => GatherFixed<long>(a, indices, token, static (values, validity, length, nulls) =>
                new Int64Array(values, validity, length, nulls, 0)),
            FloatArray a => GatherFixed<float>(a, indices, token, static (values, validity, length, nulls) =>
                new FloatArray(values, validity, length, nulls, 0)),
            DoubleArray a => GatherFixed<double>(a, indices, token, static (values, validity, length, nulls) =>
                new DoubleArray(values, validity, length, nulls, 0)),
            BooleanArray a => GatherBooleans(a, indices, token),
            Decimal128Array a => GatherFixed<Int128>(a, indices, token, (values, validity, length, nulls) =>
                new Decimal128Array(new ArrayData(a.Data.DataType, length, nulls, 0, [validity, values]))),
            Date32Array a => GatherFixed<int>(a, indices, token, static (values, validity, length, nulls) =>
                new Date32Array(values, validity, length, nulls, 0)),
            Time64Array a => GatherFixed<long>(a, indices, token, (values, validity, length, nulls) =>
                new Time64Array((Time64Type)a.Data.DataType, values, validity, length, nulls, 0)),
            TimestampArray a => GatherFixed<long>(a, indices, token, (values, validity, length, nulls) =>
                new TimestampArray((TimestampType)a.Data.DataType, values, validity, length, nulls, 0)),
            FixedSizeBinaryArray a => GatherFixedSizeBinary(a, indices, token),
            StructArray structure => StructColumns.Gather(structure, indices, token),
            ListArray list => CollectionColumns.Gather(list, indices, token),
            NullArray => new NullArray(indices.Length),
            _ => throw new NotSupportedException($"Unsupported Arrow type '{array.Data.DataType.Name}'.")
        };
    }

    // Size the destination data buffer exactly, then copy the chosen UTF-8 slices.
    // Null values need no bytes; preserve the distinction from valid empty strings in the bitmap.
    private static IArrowArray GatherVariable(BinaryArray array, ReadOnlySpan<int> indices, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (indices.IsEmpty)
            return ArrowArrayFactory.BuildArray(new ArrayData(array.Data.DataType, 0, 0, 0,
                [ArrowBuffer.Empty, new ArrowBuffer(new byte[sizeof(int)]), ArrowBuffer.Empty]));
        var offsets = array.ValueOffsets;
        bool nullable = array.NullCount != 0 || indices.Contains(-1);
        var bitmap = array.NullBitmapBuffer.Span;
        int offset = array.Offset;
        byte[] offsetsBuffer = new byte[checked((indices.Length + 1) * sizeof(int))];
        var selectedOffsets = MemoryMarshal.Cast<byte, int>(offsetsBuffer.AsSpan());
        byte[]? validity = nullable ? new byte[(int)(((long)indices.Length + 7) / 8)] : null;
        int size = 0, nulls = 0;
        for (int i = 0; i < indices.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            int row = indices[i];
            if (row >= 0 && (array.NullCount == 0 || BitUtility.GetBit(bitmap, offset + row)))
            {
                if (nullable) validity![i >> 3] |= (byte)(1 << (i & 7));
                size = checked(size + (offsets[row + 1] - offsets[row]));
            }
            else nulls++;
            selectedOffsets[i + 1] = size;
        }

        byte[] bytes = new byte[size];
        var source = array.ValueBuffer.Span;
        for (int i = 0; i < indices.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            int first = selectedOffsets[i];
            int length = selectedOffsets[i + 1] - first;
            if (length != 0)
                source.Slice(offsets[indices[i]], length).CopyTo(bytes.AsSpan(first, length));
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(array.Data.DataType, indices.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(offsetsBuffer), new ArrowBuffer(bytes)]));
    }

    private static FixedSizeBinaryArray GatherFixedSizeBinary(FixedSizeBinaryArray array, ReadOnlySpan<int> indices, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var type = (FixedSizeBinaryType)array.Data.DataType;
        int width = type.ByteWidth;
        var bytes = new byte[checked(indices.Length * width)];
        int inputNulls = array.NullCount;
        if (inputNulls == array.Length && inputNulls != 0)
            return new FixedSizeBinaryArray(new ArrayData(type, indices.Length, indices.Length, 0,
                [new ArrowBuffer(new byte[(int)(((long)indices.Length + 7) / 8)]), new ArrowBuffer(bytes)]));
        var source = array.Data.Buffers[1].Span;
        int offset = array.Offset;
        int nulls = 0;
        byte[]? validity = inputNulls == 0 && !indices.Contains(-1) ? null : new byte[(int)(((long)indices.Length + 7) / 8)];
        var bitmap = inputNulls == 0 ? default : array.Data.Buffers[0].Span;
        for (int i = 0; i < indices.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            int row = indices[i];
            if (row >= 0 && (inputNulls == 0 || BitUtility.GetBit(bitmap, offset + row)))
            {
                if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                source.Slice(checked((offset + row) * width), width).CopyTo(bytes.AsSpan(i * width, width));
            }
            else nulls++;
        }
        return new FixedSizeBinaryArray(new ArrayData(type, indices.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(bytes)]));
    }

    // Fixed-width gather writes each selected value directly into its independently owned
    // output buffers. Both raw buffers include the input offset. Decimal coefficients
    // are copied bit-for-bit without conversion through System.Decimal.
    private static IArrowArray GatherFixed<T>(IArrowArray array, ReadOnlySpan<int> indices,
        CancellationToken token, Func<ArrowBuffer, ArrowBuffer, int, int, IArrowArray> build)
        where T : unmanaged
    {
        token.ThrowIfCancellationRequested();
        byte[] bytes = new byte[checked(indices.Length * Unsafe.SizeOf<T>())];
        int inputNulls = array.NullCount;
        if (inputNulls == array.Length && inputNulls != 0)
            return build(new ArrowBuffer(bytes), new ArrowBuffer(new byte[(int)(((long)indices.Length + 7) / 8)]),
                indices.Length, indices.Length);
        var values = MemoryMarshal.Cast<byte, T>(array.Data.Buffers[1].Span).Slice(array.Offset, array.Length);
        var selected = MemoryMarshal.Cast<byte, T>(bytes.AsSpan());
        int nulls = 0;
        byte[]? validity = null;
        if (inputNulls == 0 && !indices.Contains(-1))
        {
            CopySelected(values, indices, selected, token);
        }
        else
        {
            var bitmap = array.Data.Buffers[0].Span;
            int offset = array.Offset;
            validity = new byte[(int)(((long)indices.Length + 7) / 8)];
            for (int i = 0; i < indices.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                int row = indices[i];
                if (row >= 0 && (inputNulls == 0 || BitUtility.GetBit(bitmap, offset + row)))
                {
                    validity[i >> 3] |= (byte)(1 << (i & 7));
                    selected[i] = values[row];
                }
                else nulls++;
            }
        }
        return build(new ArrowBuffer(bytes), nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!),
            indices.Length, nulls);
    }

    // Optimize just the non-null copy loop at first use. The published
    // gather handles allocation, Arrow construction and nullable inputs.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    internal static void CopySelected<T>(ReadOnlySpan<T> values, ReadOnlySpan<int> indices,
        Span<T> selected, CancellationToken token) where T : unmanaged
    {
        for (int i = 0; i < indices.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            selected[i] = values[indices[i]];
        }
    }

    private static BooleanArray GatherBooleans(BooleanArray array, ReadOnlySpan<int> indices, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        int size = (int)(((long)indices.Length + 7) / 8);
        var values = new byte[size];
        byte[]? validity = array.NullCount == 0 && !indices.Contains(-1) ? null : new byte[size];
        int nulls = 0;
        var source = array.Data.Buffers[1].Span;
        for (int i = 0; i < indices.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            int row = indices[i];
            byte mask = (byte)(1 << (i & 7));
            if (validity is not null)
            {
                if (row < 0 || array.IsNull(row)) { nulls++; continue; }
                validity[i >> 3] |= mask;
            }
            if (BitUtility.GetBit(source, array.Offset + row)) values[i >> 3] |= mask;
        }
        return new BooleanArray(new ArrayData(BooleanType.Default, indices.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(values)]));
    }

    internal static int Compare(object left, object right) => (left, right) switch
    {
        (int x, int y) => x.CompareTo(y),
        (long x, long y) => x.CompareTo(y),
        (int x, long y) => ((long)x).CompareTo(y),
        (long x, int y) => x.CompareTo((long)y),
        (Int128 x, Int128 y) => x.CompareTo(y),
        (float x, float y) => CompareDouble(x, y),
        (double x, double y) => CompareDouble(x, y),
        (bool x, bool y) => x.CompareTo(y),
        (string x, string y) => CompareUtf8(x, y),
        (byte[] x, byte[] y) => x.AsSpan().SequenceCompareTo(y),
        (object?[] x, object?[] y) => CompareStruct(x, y),
        _ => throw new ArgumentException($"Cannot compare {left.GetType().Name} and {right.GetType().Name}.")
    };

    internal static int CompareStruct(object?[] left, object?[] right)
    {
        int count = Math.Min(left.Length, right.Length);
        for (int i = 0; i < count; i++)
        {
            var a = left[i];
            var b = right[i];
            if (a is null && b is null) continue;
            if (a is null) return -1;
            if (b is null) return 1;
            int order = Compare(a, b);
            if (order != 0) return order;
        }
        return left.Length.CompareTo(right.Length);
    }

    internal static bool ValueEquals(object? left, object? right)
    {
        if (ReferenceEquals(left, right)) return true;
        if (left is null || right is null) return false;
        if (left is byte[] lb && right is byte[] rb) return lb.AsSpan().SequenceEqual(rb);
        if (left is object?[] ls && right is object?[] rs)
        {
            if (ls.Length != rs.Length) return false;
            for (int i = 0; i < ls.Length; i++)
                if (!ValueEquals(ls[i], rs[i])) return false;
            return true;
        }
        if (left is double ld && right is double rd) return CompareDouble(ld, rd) == 0;
        if (left is float lf && right is float rf) return CompareDouble(lf, rf) == 0;
        return left.Equals(right);
    }

    internal static int ValueHashCode(object? value)
    {
        if (value is null) return 0;
        if (value is byte[] bytes)
        {
            var hash = new HashCode();
            hash.Add(bytes.Length);
            hash.AddBytes(bytes);
            return hash.ToHashCode();
        }
        if (value is object?[] fields)
        {
            var hash = new HashCode();
            hash.Add(fields.Length);
            foreach (var field in fields) hash.Add(ValueHashCode(field));
            return hash.ToHashCode();
        }
        if (value is double d) return double.IsNaN(d) ? 0x7ff8_0000 : d == 0.0 ? 0 : d.GetHashCode();
        if (value is float f) return float.IsNaN(f) ? 0x7fc0_0000 : f == 0.0f ? 0 : f.GetHashCode();
        return value.GetHashCode();
    }

    internal static int CompareDouble(double x, double y)
    {
        if (double.IsNaN(x)) return double.IsNaN(y) ? 0 : 1;
        return double.IsNaN(y) ? -1 : x.CompareTo(y);
    }

    // Valid UTF-8 sorts by Unicode scalar value. UTF-16 ordinal comparison differs for astral characters.
    internal static int CompareUtf8(string x, string y)
    {
        // Skip equal UTF-16 code units in bulk. A differing surrogate may
        // start a scalar or complete one that straddles the common prefix.
        int common = x.AsSpan().CommonPrefixLength(y.AsSpan());
        if (common == x.Length || common == y.Length) return x.Length.CompareTo(y.Length);
        if (!char.IsSurrogate(x[common]) && !char.IsSurrogate(y[common]))
            return x[common].CompareTo(y[common]);
        return CompareRunes(x, y);
    }

    private static int CompareRunes(string x, string y)
    {
        var left = x.EnumerateRunes();
        var right = y.EnumerateRunes();
        while (left.MoveNext())
        {
            if (!right.MoveNext()) return 1;
            int comparison = left.Current.Value.CompareTo(right.Current.Value);
            if (comparison != 0) return comparison;
        }
        return right.MoveNext() ? -1 : 0;
    }
}
