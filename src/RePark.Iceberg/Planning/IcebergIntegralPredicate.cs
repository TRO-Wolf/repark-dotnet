using System.Buffers.Binary;

namespace QEngine.Iceberg;

public enum IcebergComparison { Equal, NotEqual, Less, LessOrEqual, Greater, GreaterOrEqual }

/// <summary>Inclusive projection for an integral field. Unknown evidence always retains the candidate.</summary>
public sealed record IcebergIntegralPredicate(int FieldId, IcebergComparison Comparison, long Value, string? SourceType = null)
{
    public bool MayMatch(IcebergDataFile file, IcebergPartitionSpec spec) => MayMatch(file, spec, useFileStatistics: true);

    public bool MayMatch(IcebergDataFile file, IcebergPartitionSpec spec, bool useFileStatistics)
    {
        if (!MayMatchPartition(file, spec)) return false;
        if (!useFileStatistics) return true;
        if (file.LowerBounds is null || file.UpperBounds is null ||
            !file.LowerBounds.TryGetValue(FieldId, out var lower) || !file.UpperBounds.TryGetValue(FieldId, out var upper) ||
            lower.Length != upper.Length) return true;
        return lower.Length switch
        {
            4 => MayMatch(BinaryPrimitives.ReadInt32LittleEndian(lower), BinaryPrimitives.ReadInt32LittleEndian(upper)),
            8 => MayMatch(BinaryPrimitives.ReadInt64LittleEndian(lower), BinaryPrimitives.ReadInt64LittleEndian(upper)),
            _ => true
        };
    }

    /// <summary>Inclusive writer-spec projection without consulting optional file statistics.</summary>
    public bool MayMatchPartition(IcebergDataFile file, IcebergPartitionSpec spec)
    {
        if (!Enum.IsDefined(Comparison)) throw new ArgumentOutOfRangeException(nameof(Comparison));
        foreach (var field in spec.Fields)
        {
            if (field.SourceId != FieldId || field.Transform == "void" ||
                !file.Partition.TryGetValue(field.FieldId, out var value)) continue;
            var known = field.Transform is "identity" or "year" or "month" or "day" or "hour" ||
                field.Transform.StartsWith("bucket[", StringComparison.Ordinal) || field.Transform.StartsWith("truncate[", StringComparison.Ordinal);
            if (!known) continue;
            if (value is null) return false; // Known non-void transforms propagate a null source.
            if (value is not (int or long)) continue;
            var partition = value is int integer ? integer : (long)value;
            if (field.Transform == "identity")
            {
                if (!MayMatch(partition, partition)) return false;
                continue;
            }
            if (Comparison == IcebergComparison.NotEqual) continue;
            var bucket = field.Transform.StartsWith("bucket[", StringComparison.Ordinal);
            if (bucket && Comparison != IcebergComparison.Equal) continue;
            // int/date use epoch-day/int32 representations; temporal timestamp transforms use microseconds.
            // Without the source type, applying a temporal or truncation projection could be incorrect.
            var type = SourceType ?? (bucket ? "long" : null);
            if (type is null) continue;
            if (type is not ("int" or "long" or "date" or "time" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns")) continue;
            if (type is "int" or "date" && Value is < int.MinValue or > int.MaxValue)
            {
                if (Comparison == IcebergComparison.Equal) return false;
                continue;
            }
            object source = type is "int" or "date" ? (object)(int)Value : Value;
            object? projected;
            try { projected = IcebergTransforms.Apply(field.Transform, type, source); }
            catch (Exception error) when (error is ArgumentException or NotSupportedException or OverflowException) { continue; }
            if (projected is not (int or long)) continue;
            var bound = projected is int projectedInt ? projectedInt : (long)projected;
            if (Comparison == IcebergComparison.Equal)
            {
                if (partition != bound) return false;
                continue;
            }
            // Hour's int result wraps at timestamp extremes. Do not assume monotonicity across that range.
            if (field.Transform == "hour") continue;
            if (field.Transform.StartsWith("truncate[", StringComparison.Ordinal))
            {
                var parameter = field.Transform.AsSpan("truncate[".Length, field.Transform.Length - "truncate[".Length - 1);
                if (!int.TryParse(parameter, out var width) || width <= 0 || partition % width != 0) continue;
                // Java truncation wraps at the minimum integer; wrapped partitions are retained above.
                if (type is "int" && Value - (long)width < int.MinValue || type is "long" && Value < long.MinValue + width) continue;
            }
            var mayMatch = Comparison switch
            {
                IcebergComparison.Less or IcebergComparison.LessOrEqual => partition <= bound,
                IcebergComparison.Greater or IcebergComparison.GreaterOrEqual => partition >= bound,
                _ => true
            };
            if (!mayMatch) return false;
        }
        return true;
    }

    internal bool MayMatch(long min, long max) => min > max || Comparison switch
    {
        IcebergComparison.Equal => min <= Value && max >= Value,
        IcebergComparison.NotEqual => min != Value || max != Value,
        IcebergComparison.Less => min < Value,
        IcebergComparison.LessOrEqual => min <= Value,
        IcebergComparison.Greater => max > Value,
        IcebergComparison.GreaterOrEqual => max >= Value,
        _ => throw new ArgumentOutOfRangeException(nameof(Comparison))
    };
}
