using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;

namespace QEngine;

public static partial class IcebergDataWriter
{
    private static void ValidateMapKeys(StructArray entries, ArrowBuffer offsets, int length, CancellationToken token)
    {
        var ranges = MemoryMarshal.Cast<byte, int>(offsets.Span);
        var comparer = new MapKeyComparer(entries.Fields[0]);
        HashSet<int>? unique = null;
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            int start = ranges[row], end = ranges[row + 1];
            if (end - start <= 1) continue;
            if (end - start == 2)
            {
                if (comparer.Equals(start, start + 1)) throw DuplicateKey();
                continue;
            }
            unique ??= new HashSet<int>(comparer);
            unique.Clear();
            for (int entry = start; entry < end; entry++)
            {
                if ((entry & 1023) == 0) token.ThrowIfCancellationRequested();
                if (!unique.Add(entry)) throw DuplicateKey();
            }
        }
        static InvalidDataException DuplicateKey() => new("Iceberg map keys must be unique within each map.");
    }

    // Keys have already been checked for nulls. Store only their child positions
    // so validation never boxes primitives or copies UTF-8 and binary payloads.
    private sealed class MapKeyComparer(IArrowArray keys) : IEqualityComparer<int>
    {
        public bool Equals(int x, int y) => keys switch
        {
            BinaryArray a => a.GetBytes(x).SequenceEqual(a.GetBytes(y)),
            BooleanArray a => a.GetValue(x) == a.GetValue(y),
            Int32Array a => a.Values[x] == a.Values[y],
            Int64Array a => a.Values[x] == a.Values[y],
            Date32Array a => a.Values[x] == a.Values[y],
            Time64Array a => a.Values[x] == a.Values[y],
            TimestampArray a => a.Values[x] == a.Values[y],
            Decimal128Array a => DecimalMath.Read(a, x) == DecimalMath.Read(a, y),
            FixedSizeBinaryArray a => a.GetBytes(x).SequenceEqual(a.GetBytes(y)),
            FloatArray a => a.Values[x].Equals(a.Values[y]),
            DoubleArray a => a.Values[x].Equals(a.Values[y]),
            _ => throw new NotSupportedException($"Unsupported map key type '{keys.Data.DataType.Name}'.")
        };

        private static int HashBytes(ReadOnlySpan<byte> bytes)
        {
            var hash = new HashCode();
            hash.AddBytes(bytes);
            return hash.ToHashCode();
        }

        public int GetHashCode(int index) => keys switch
        {
            BinaryArray a => HashBytes(a.GetBytes(index)),
            BooleanArray a => a.GetValue(index).GetHashCode(),
            Int32Array a => a.Values[index].GetHashCode(),
            Int64Array a => a.Values[index].GetHashCode(),
            Date32Array a => a.Values[index].GetHashCode(),
            Time64Array a => a.Values[index].GetHashCode(),
            TimestampArray a => a.Values[index].GetHashCode(),
            Decimal128Array a => DecimalMath.Read(a, index).GetHashCode(),
            FixedSizeBinaryArray a => HashBytes(a.GetBytes(index)),
            FloatArray a => a.Values[index].GetHashCode(),
            DoubleArray a => a.Values[index].GetHashCode(),
            _ => throw new NotSupportedException($"Unsupported map key type '{keys.Data.DataType.Name}'.")
        };
    }
}
