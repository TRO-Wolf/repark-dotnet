using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

// Wire-stable encoding and finalizer. Changes require a new hash version.
internal sealed class ShuffleHash
{
    private const ulong Offset = 14695981039346656037UL;
    private const ulong Prime = 1099511628211UL;
    private readonly int[] keys;
    private readonly ulong seed;

    internal ShuffleHash(Schema schema, IReadOnlyList<string> names)
    {
        ArgumentNullException.ThrowIfNull(names);
        if (names.Count == 0 || names.Distinct(StringComparer.Ordinal).Count() != names.Count)
            throw new ArgumentException("Shuffle keys must be nonempty and unique.");
        foreach (var field in schema.FieldsList)
            if (!ArrowValues.IsSupported(field.DataType))
                throw new NotSupportedException($"Unsupported shuffle output type '{field.DataType.Name}'.");
        keys = new int[names.Count];
        ulong hash = Word(Byte(Offset, 1), (uint)names.Count, 4);
        for (int i = 0; i < keys.Length; i++)
        {
            ArgumentException.ThrowIfNullOrEmpty(names[i]);
            int column = schema.GetFieldIndex(names[i], StringComparer.Ordinal);
            if (column < 0) throw new ArgumentException($"Unknown shuffle key '{names[i]}'.");
            keys[i] = column;
            hash = Descriptor(hash, schema.GetFieldByIndex(column).DataType);
        }
        seed = hash;
    }

    private static ulong Byte(ulong hash, byte value) => unchecked((hash ^ value) * Prime);

    private static ulong Word(ulong hash, ulong bits, int width)
    {
        for (int i = 0; i < width; i++, bits >>= 8) hash = Byte(hash, (byte)bits);
        return hash;
    }

    private static ulong Bytes(ulong hash, ReadOnlySpan<byte> bytes, CancellationToken token)
    {
        while (!bytes.IsEmpty)
        {
            token.ThrowIfCancellationRequested();
            int n = Math.Min(bytes.Length, 8192);
            foreach (byte value in bytes[..n]) hash = Byte(hash, value);
            bytes = bytes[n..];
        }
        return hash;
    }

    private static ulong Descriptor(ulong hash, IArrowType type)
    {
        byte tag = type switch
        {
            NullType => 0, BooleanType => 1, Int32Type => 2, Int64Type => 3, DoubleType => 4,
            StringType => 5, Date32Type => 6, TimestampType => 7, Decimal128Type => 8, FloatType => 9,
            _ => throw new NotSupportedException($"Unsupported shuffle key type '{type.Name}'.")
        };
        hash = Byte(hash, tag);
        if (type is Decimal128Type d) return Byte(Byte(hash, (byte)d.Precision), (byte)d.Scale);
        if (type is not TimestampType t) return hash;
        byte unit = t.Unit switch
        {
            TimeUnit.Second => 0, TimeUnit.Millisecond => 1, TimeUnit.Microsecond => 2, TimeUnit.Nanosecond => 3,
            _ => throw new ArgumentException("Unknown timestamp unit.")
        };
        var zone = Encoding.UTF8.GetBytes(t.Timezone ?? "");
        return Bytes(Word(Byte(hash, unit), (uint)zone.Length, 4), zone, default);
    }

    internal void Compute(RecordBatch batch, int start, Span<ulong> hashes, CancellationToken token)
    {
        hashes.Fill(seed);
        foreach (var key in keys)
        {
            var column = batch.Column(key);
            bool allValid = column.NullCount == 0;
            for (int i = 0; i < hashes.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                int row = start + i;
                if (!allValid && column.IsNull(row)) hashes[i] = Byte(hashes[i], 0);
                else
                {
                    ulong h = Byte(hashes[i], 1);
                    hashes[i] = column switch
                    {
                        BooleanArray x => Byte(h, x.GetValue(row)!.Value ? (byte)1 : (byte)0),
                        Int32Array x => Word(h, unchecked((uint)x.Values[row]), 4),
                        Int64Array x => Word(h, unchecked((ulong)x.Values[row]), 8),
                        FloatArray x => Word(h, FloatBits(x.Values[row]), 4),
                        DoubleArray x => Word(h, DoubleBits(x.Values[row]), 8),
                        StringArray x => Text(h, x.GetBytes(row), token),
                        Date32Array x => Word(h, unchecked((uint)x.Values[row]), 4),
                        TimestampArray x => Word(h, unchecked((ulong)x.Values[row]), 8),
                        Decimal128Array x => Bytes(h, x.GetBytes(row), default),
                        _ => throw new InvalidDataException("Expected a supported non-null shuffle value.")
                    };
                }
            }
        }
    }

    private static ulong Text(ulong hash, ReadOnlySpan<byte> value, CancellationToken token) =>
        Bytes(Word(hash, (uint)value.Length, 4), value, token);

    private static ulong FloatBits(float value) => float.IsNaN(value) ? 0x7fc00000UL :
        value == 0 ? 0UL : unchecked((uint)BitConverter.SingleToInt32Bits(value));

    private static ulong DoubleBits(double value) => double.IsNaN(value) ? 0x7ff8000000000000UL :
        value == 0 ? 0UL : BitConverter.DoubleToUInt64Bits(value);

    internal static int Bucket(ulong hash, int count)
    {
        unchecked
        {
            hash = (hash ^ (hash >> 33)) * 0xff51afd7ed558ccdUL;
            hash = (hash ^ (hash >> 33)) * 0xc4ceb9fe1a85ec53UL;
            return (int)((hash ^ (hash >> 33)) % (uint)count);
        }
    }
}
