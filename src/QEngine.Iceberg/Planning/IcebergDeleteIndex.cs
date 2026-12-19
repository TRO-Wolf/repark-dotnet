namespace QEngine.Iceberg;

/// <summary>Iceberg v2 scan planning rules. Physical file sequence never determines row visibility.</summary>
internal sealed class IcebergDeleteIndex
{
    private readonly Dictionary<Partition, List<IcebergManifestEntry>> partitions = new();
    private readonly List<IcebergManifestEntry> global = [];

    internal void Add(int specId, IcebergManifestEntry entry, bool unpartitionedSpec = false)
    {
        var file = entry.DataFile;
        // Keep applicability and identity only. Bounds, size maps and split offsets can dominate memory.
        entry = entry with
        {
            DataFile = file with
            {
                ColumnSizes = null, UpperBounds = null, LowerBounds = null, NullValueCounts = null, ValueCounts = null,
                NaNValueCounts = null, SplitOffsets = null, PartitionFieldNames = EmptyNames
            }
        };
        if (file.Content == IcebergFileContent.EqualityDeletes && (file.Partition.Count == 0 || unpartitionedSpec))
        {
            global.Add(entry);
            return;
        }
        var key = new Partition(specId, file.Partition);
        if (!partitions.TryGetValue(key, out var bucket)) partitions.Add(key, bucket = []);
        bucket.Add(entry);
    }

    private static readonly IReadOnlyDictionary<int, string> EmptyNames = new Dictionary<int, string>().AsReadOnly();

    internal IReadOnlyList<IcebergManifestEntry> Match(int specId, IcebergManifestEntry data, CancellationToken token)
    {
        List<IcebergManifestEntry>? result = null;
        int dvCount = 0;
        Include(global);
        if (partitions.TryGetValue(new(specId, data.DataFile.Partition), out var bucket)) Include(bucket);
        if (dvCount > 1)
            throw new InvalidDataException($"Iceberg v3 data file '{data.DataFile.FilePath}' cannot have multiple live deletion vectors in one snapshot.");
        return result is null ? Array.Empty<IcebergManifestEntry>() : result.AsReadOnly();

        void Include(List<IcebergManifestEntry> entries)
        {
            foreach (var delete in entries)
            {
                token.ThrowIfCancellationRequested();
                var file = delete.DataFile;
                if (file.Content == IcebergFileContent.EqualityDeletes
                    ? data.SequenceNumber < delete.SequenceNumber
                    : data.SequenceNumber <= delete.SequenceNumber &&
                        (file.ReferencedDataFile is null || file.ReferencedDataFile == data.DataFile.FilePath))
                {
                    if (file.IsDeletionVector) dvCount++;
                    (result ??= []).Add(delete);
                }
            }
        }
    }

    private readonly struct Partition(int specId, IReadOnlyDictionary<int, object?> values) : IEquatable<Partition>
    {
        private readonly int spec = specId;
        private readonly IReadOnlyDictionary<int, object?> fields = values;

        public bool Equals(Partition other)
        {
            if (spec != other.spec || fields.Count != other.fields.Count) return false;
            foreach (var (id, value) in fields)
                if (!other.fields.TryGetValue(id, out object? right) || !Equal(value, right)) return false;
            return true;
        }

        private static bool Equal(object? left, object? right) => (left, right) switch
        {
            (byte[] a, byte[] b) => a.AsSpan().SequenceEqual(b),
            (float a, float b) when a == 0 && b == 0 => float.IsNegative(a) == float.IsNegative(b),
            (double a, double b) when a == 0 && b == 0 => double.IsNegative(a) == double.IsNegative(b),
            _ => Equals(left, right)
        };

        public override bool Equals(object? obj) => obj is Partition other && Equals(other);

        public override int GetHashCode()
        {
            int hash = spec;
            foreach (var (id, value) in fields)
            {
                var part = new HashCode();
                part.Add(id);
                if (value is byte[] bytes) part.AddBytes(bytes);
                else part.Add(value);
                hash ^= part.ToHashCode();
            }
            return hash;
        }
    }
}
