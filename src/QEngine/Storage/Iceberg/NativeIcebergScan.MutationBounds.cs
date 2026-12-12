using System.Text;
using System.Text.Json;
using System.Text.Unicode;
using QEngine.Iceberg;

namespace QEngine;

internal static partial class NativeIcebergScan
{
    // Counts apply to direct, unrepeated columns. Missing or contradictory metrics are not proof.
    private static bool MayMatchNull(IcebergDataFile file, int id, bool isNull)
    {
        if (file.ValueCounts is null || !file.ValueCounts.TryGetValue(id, out long count) ||
            count != file.RecordCount || file.NullValueCounts is null ||
            !file.NullValueCounts.TryGetValue(id, out long nulls) || nulls < 0 || nulls > count) return true;
        if (isNull) return nulls != 0;
        return nulls != count || file.LowerBounds?.ContainsKey(id) == true || file.UpperBounds?.ContainsKey(id) == true;
    }

    private static Func<IcebergDataFile, IcebergPartitionSpec, bool>? BindByteBounds(IcebergNestedField field,
        JsonElement literal, string op, bool reversed, Func<IcebergDataFile, IcebergPartitionSpec, bool>? partition)
    {
        byte[] value;
        bool text = field.Type.Name == "string";
        if (text && literal.ValueKind == JsonValueKind.String)
            value = Encoding.UTF8.GetBytes(literal.GetString()!);
        else if (field.Type.Name == "boolean" && literal.ValueKind is JsonValueKind.True or JsonValueKind.False &&
            op is "eq" or "ne")
            value = [literal.GetBoolean() ? (byte)1 : (byte)0];
        else return null;

        if (reversed) op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        return (file, spec) =>
        {
            if (partition is not null && !partition(file, spec)) return false;
            if (file.LowerBounds is null || file.UpperBounds is null ||
                !file.LowerBounds.TryGetValue(field.Id, out var lower) ||
                !file.UpperBounds.TryGetValue(field.Id, out var upper)) return true;
            if (text ? !Utf8.IsValid(lower) || !Utf8.IsValid(upper) :
                lower.Length != 1 || upper.Length != 1 || lower[0] > 1 || upper[0] > 1) return true;
            if (lower.AsSpan().SequenceCompareTo(upper) > 0) return true;
            // Iceberg string bounds and the native string comparator both order unsigned UTF-8 bytes.
            int lo = lower.AsSpan().SequenceCompareTo(value);
            int hi = upper.AsSpan().SequenceCompareTo(value);
            return op switch
            {
                "eq" => lo <= 0 && hi >= 0,
                "ne" => lo != 0 || hi != 0,
                "lt" => lo < 0,
                "le" => lo <= 0,
                "gt" => hi > 0,
                "ge" => hi >= 0,
                _ => true
            };
        };
    }
}
