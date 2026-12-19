using System.Buffers.Binary;
using System.Numerics;
using System.Text;

namespace QEngine.Iceberg;

/// <summary>
/// Canonical, typed identities for dynamic replacement. Keys retain at most 16 MiB across 1,024
/// partitions. Bytes and decimals compare by value, NaNs normalize, and signed zero stays distinct.
/// </summary>
internal sealed class IcebergPartitionOverwriteKeys
{
    private const int MaxKeyBytes = 16 << 20;
    private readonly (IcebergPartitionField Field, IcebergPrimitiveType Type)[] fields;
    private readonly HashSet<Key> touched = [];

    internal IcebergPartitionOverwriteKeys(IcebergSchema schema, IcebergPartitionSpec spec, IReadOnlyList<IcebergDataFile> added)
    {
        fields = spec.Fields.Select(field => (field, IcebergManifestAvroSchemas.PartitionType(schema, field))).ToArray();
        long bytes = 0;
        foreach (var file in added)
        {
            var key = Encode(file.Partition);
            if (!touched.Add(key)) continue;
            bytes += key.Bytes.Length + 64L;
            if (touched.Count > 1024 || bytes > MaxKeyBytes)
                throw new InvalidDataException("Partition overwrite exceeds its 1,024 partition or 16 MiB retained key limit.");
        }
    }

    internal bool Contains(IReadOnlyDictionary<int, object?> partition) => touched.Contains(Encode(partition));

    /// <summary>
    /// Map a partition tuple from an evolved historical spec into the current spec when both specs share the same
    /// active (non-void) partition fields. Returns false if the historical spec uses incompatible active partitioning.
    /// </summary>
    internal bool TryProjectFromHistoricalSpec(IcebergPartitionSpec historicalSpec,
        IReadOnlyDictionary<int, object?> historicalPartition, out IReadOnlyDictionary<int, object?> projected)
    {
        var activeCurrent = fields.Where(f => f.Field.Transform != "void").ToArray();
        var activeHistorical = historicalSpec.Fields.Where(f => f.Transform != "void").ToArray();
        if (activeCurrent.Length != activeHistorical.Length)
        {
            projected = historicalPartition;
            return false;
        }
        var byKey = new Dictionary<(int SourceId, string Transform), int>(activeHistorical.Length);
        foreach (var hf in activeHistorical)
            byKey[(hf.SourceId, hf.Transform)] = hf.FieldId;
        var mapped = new Dictionary<int, object?>(fields.Length);
        foreach (var (cf, _) in fields)
        {
            if (cf.Transform == "void")
            {
                mapped[cf.FieldId] = null;
                continue;
            }
            if (!byKey.TryGetValue((cf.SourceId, cf.Transform), out int histFieldId) ||
                !historicalPartition.TryGetValue(histFieldId, out object? val))
            {
                projected = historicalPartition;
                return false;
            }
            mapped[cf.FieldId] = val;
        }
        projected = mapped;
        return true;
    }

    private Key Encode(IReadOnlyDictionary<int, object?> partition)
    {
        if (partition.Count != fields.Length || fields.Any(field => !partition.ContainsKey(field.Field.FieldId)))
            throw new InvalidDataException("Partition tuple does not match the current partition spec.");
        using var output = new MemoryStream();
        Span<byte> frame = stackalloc byte[4];
        foreach (var (field, type) in fields)
        {
            BinaryPrimitives.WriteInt32LittleEndian(frame, field.FieldId);
            output.Write(frame);
            var value = partition[field.FieldId];
            output.WriteByte(value is null ? (byte)0 : (byte)1);
            if (value is null) continue;
            if (field.Transform == "void") throw new InvalidDataException("Void partition values must be null.");
            try
            {
                // Check variable values before allocating their canonical copy.
                long length = value switch
                {
                    string text => Encoding.UTF8.GetByteCount(text), byte[] raw => raw.LongLength,
                    ReadOnlyMemory<byte> raw => raw.Length, Memory<byte> raw => raw.Length, _ => 0
                };
                if (length > MaxKeyBytes - output.Length - 4)
                    throw new InvalidDataException("Partition overwrite key exceeds 16 MiB.");
                byte[] bytes = IcebergSingleValue.Encode(type, Normalize(type, value));
                if (bytes.Length > MaxKeyBytes - output.Length - 4)
                    throw new InvalidDataException("Partition overwrite key exceeds 16 MiB.");
                BinaryPrimitives.WriteInt32LittleEndian(frame, bytes.Length);
                output.Write(frame);
                output.Write(bytes);
            }
            catch (Exception error) when (error is ArgumentException or OverflowException)
            { throw new InvalidDataException("Partition value does not match its Iceberg transform result type.", error); }
        }
        if (output.Length > MaxKeyBytes) throw new InvalidDataException("Partition overwrite key exceeds 16 MiB.");
        return new(output.ToArray());
    }

    private static object Normalize(IcebergPrimitiveType type, object value)
    {
        if (type.Precision.HasValue)
        {
            if (value is byte[] or Memory<byte> or ReadOnlyMemory<byte>)
                return IcebergSingleValue.Decode(type, IcebergSingleValue.Bytes(value));
            var number = value is decimal clr ? IcebergDecimal.Parse(clr.ToString(System.Globalization.CultureInfo.InvariantCulture)) :
                value is IcebergDecimal exact ? exact : throw new InvalidDataException("Invalid decimal partition value.");
            int delta = type.Scale!.Value - number.Scale;
            if (delta >= 0) return new IcebergDecimal(number.UnscaledValue * BigInteger.Pow(10, delta), type.Scale.Value);
            var coefficient = BigInteger.DivRem(number.UnscaledValue, BigInteger.Pow(10, -delta), out var remainder);
            if (remainder != 0) throw new InvalidDataException("Decimal partition has a different scale.");
            return new IcebergDecimal(coefficient, type.Scale.Value);
        }
        return (type.Name, value) switch
        {
            ("uuid", byte[] or Memory<byte> or ReadOnlyMemory<byte>) => IcebergSingleValue.Decode(type, IcebergSingleValue.Bytes(value)),
            ("double", float single) => (double)single,
            ("date", DateOnly date) => date.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber,
            ("time", TimeOnly time) => Microseconds(time.Ticks),
            ("timestamp", DateTime local) when local.Kind == DateTimeKind.Unspecified => Microseconds(local.Ticks - DateTime.UnixEpoch.Ticks),
            ("timestamptz", DateTime utc) when utc.Kind == DateTimeKind.Utc => Microseconds(utc.Ticks - DateTime.UnixEpoch.Ticks),
            ("timestamptz", DateTimeOffset utc) => Microseconds(utc.UtcTicks - DateTime.UnixEpoch.Ticks),
            _ => value
        };
    }

    private static long Microseconds(long ticks) => ticks % 10 == 0 ? ticks / 10 :
        throw new InvalidDataException("Partition timestamp has sub-microsecond precision.");

    private sealed class Key(byte[] bytes) : IEquatable<Key>
    {
        internal byte[] Bytes { get; } = bytes;
        public bool Equals(Key? other) => other is not null && Bytes.AsSpan().SequenceEqual(other.Bytes);
        public override bool Equals(object? obj) => obj is Key other && Equals(other);
        public override int GetHashCode()
        {
            var hash = new HashCode();
            foreach (byte value in Bytes) hash.Add(value);
            return hash.ToHashCode();
        }
    }
}
