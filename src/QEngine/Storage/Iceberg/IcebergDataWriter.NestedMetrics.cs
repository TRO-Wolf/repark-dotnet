using System.Buffers.Binary;
using System.Security.Cryptography;
using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    // v1 remains frozen for primitive writes and CreateEmpty retry guards. v2 adds a
    // recursively framed schema: child IDs, names, requiredness and complete types
    // participate, including synthetic list element and map key/value fields.
    private static void HashNestedType(IncrementalHash digest, IcebergType type)
    {
        switch (type)
        {
            case IcebergStructType structure:
                AppendNumber(structure.Fields.Count);
                foreach (var child in structure.Fields) Field(child.Id, child.Name, child.Required, child.Type);
                break;
            case IcebergListType list:
                Field(list.ElementId, "element", list.ElementRequired, list.ElementType);
                break;
            case IcebergMapType map:
                Field(map.KeyId, "key", true, map.KeyType);
                Field(map.ValueId, "value", map.ValueRequired, map.ValueType);
                break;
        }
        void Field(int id, string name, bool required, IcebergType child)
        {
            AppendNumber(id);
            HashBytes(digest, System.Text.Encoding.UTF8.GetBytes(name));
            HashBytes(digest, System.Text.Encoding.UTF8.GetBytes(child.Name));
            digest.AppendData(required ? new byte[] { 1 } : new byte[] { 0 });
            HashNestedType(digest, child);
        }
        void AppendNumber(int value)
        {
            Span<byte> number = stackalloc byte[4];
            BinaryPrimitives.WriteInt32LittleEndian(number, value);
            digest.AppendData(number);
        }
    }

    private static IEnumerable<Binding> MetricLeaves(IEnumerable<Binding> bindings)
    {
        foreach (var binding in bindings)
        {
            if (binding.Iceberg.Type.Name == "unknown") continue;
            if (binding.Iceberg.Type is IcebergPrimitiveType) yield return binding;
            else foreach (var leaf in MetricLeaves(binding.Children!))
                yield return leaf;
        }
    }

    private static IEnumerable<(Binding Binding, string Path)> UnrepeatedMetricLeavesWithPaths(IEnumerable<Binding> bindings, string prefix)
    {
        foreach (var binding in bindings)
        {
            if (binding.Iceberg.Type.Name == "unknown") continue;
            string path = prefix.Length == 0 ? binding.Iceberg.Name : prefix + "." + binding.Iceberg.Name;
            if (binding.Iceberg.Type is IcebergPrimitiveType) yield return (binding, path);
            else if (binding.Iceberg.Type is IcebergStructType)
                foreach (var leaf in UnrepeatedMetricLeavesWithPaths(binding.Children!, path)) yield return leaf;
        }
    }

    private static void ObserveNestedMetricsBatch(RecordBatch batch, Binding[] bindings, ColumnMetrics[]? columns,
        IncrementalHash? digest, CancellationToken token)
    {
        var metrics = columns?.ToDictionary(column => column.Id);
        Span<byte> scratch = stackalloc byte[32 * 1024];
        var hash = new MetricsDigestBuffer(digest, scratch);
        for (var row = 0; row < batch.Length; row++)
            for (var column = 0; column < bindings.Length; column++)
                ObserveNestedValue(batch.Column(column), row, bindings[column], metrics, repeated: false, ref hash, token);
        hash.Flush();
    }

    private static void ObserveNestedValue(IArrowArray array, int row, Binding binding,
        Dictionary<int, ColumnMetrics>? metrics, bool repeated, ref MetricsDigestBuffer hash, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (array.IsNull(row))
        {
            if (binding.Iceberg.Required)
                throw new InvalidDataException($"Iceberg required field '{binding.Iceberg.Name}' contains null.");
            hash.AppendNull();
            if (!repeated) ObserveAbsentMetrics(binding, metrics);
            return;
        }
        switch (binding.Iceberg.Type)
        {
            case IcebergStructType:
                var fields = ((StructArray)array).Fields;
                hash.AppendContainer(2, binding.Children!.Length);
                for (var child = 0; child < binding.Children.Length; child++)
                    ObserveNestedValue(fields[child], row, binding.Children[child], metrics, repeated, ref hash, token);
                break;
            case IcebergListType:
                // A partitioned write already validated and hashed the input in order.
                // Repeated descendants have no per-file scalar metrics to collect.
                if (!hash.Enabled) break;
                var list = (ListArray)array;
                var first = list.ValueOffsets[row];
                var end = list.ValueOffsets[row + 1];
                hash.AppendContainer(3, end - first);
                for (var child = first; child < end; child++)
                    ObserveNestedValue(list.Values, child, binding.Children![0], metrics, repeated: true, ref hash, token);
                break;
            case IcebergMapType:
                if (!hash.Enabled) break;
                // Keep entry order in the retry identity, matching ordered Arrow payloads.
                var map = (ListArray)array;
                var entries = ((StructArray)map.Values).Fields;
                var start = map.ValueOffsets[row];
                var stop = map.ValueOffsets[row + 1];
                hash.AppendContainer(4, stop - start);
                for (var entry = start; entry < stop; entry++)
                {
                    ObserveNestedValue(entries[0], entry, binding.Children![0], metrics, repeated: true, ref hash, token);
                    ObserveNestedValue(entries[1], entry, binding.Children[1], metrics, repeated: true, ref hash, token);
                }
                break;
            default:
                var column = !repeated ? metrics?.GetValueOrDefault(binding.Iceberg.Id) : null;
                ObservePrimitive(array, row, binding, column, ref hash);
                break;
        }
    }

    private static void ObserveAbsentMetrics(Binding binding, Dictionary<int, ColumnMetrics>? metrics)
    {
        if (metrics is null) return;
        if (binding.Iceberg.Type.Name == "unknown") return;
        if (binding.Iceberg.Type is IcebergPrimitiveType)
        {
            if (metrics.TryGetValue(binding.Iceberg.Id, out var col)) col.ObserveNull();
        }
        else if (binding.Iceberg.Type is IcebergStructType)
            foreach (var child in binding.Children!) ObserveAbsentMetrics(child, metrics);
        // Repeated leaves have no row-level scalar metrics. Null/empty containers
        // create Parquet definition-level placeholders, not logical element values.
    }
}
