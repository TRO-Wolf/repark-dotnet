using System.Buffers.Binary;
using System.Text.Json;
using ParquetSharp;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

internal static class IcebergParquetRangePlan
{
    internal static IcebergSparseReadPlan Create(string path, IcebergDataFile file, IcebergNestedField[] logical,
        IReadOnlySet<int> requiredIds, JsonElement? predicate, CancellationToken token, QueryResources resources, bool metadataOnly = false,
        IReadOnlySet<int>? selectedFieldIds = null, IReadOnlyList<IcebergNameMapping>? nameMapping = null)
    {
        using var memory = resources.MemoryAccount("Iceberg sparse Parquet footer");
        using var stream = File.OpenRead(path);
        if (stream.Length < 12) throw new InvalidDataException("Invalid sparse Parquet file length.");
        stream.Position = stream.Length - 8;
        Span<byte> tail = stackalloc byte[8]; stream.ReadExactly(tail);
        int length = BinaryPrimitives.ReadInt32LittleEndian(tail);
        if (length <= 0 || length > 16 << 20 || length > stream.Length - 12) throw new InvalidDataException("Invalid sparse Parquet footer length.");
        memory.Reserve(checked(length * 8L));
        byte[] footer = new byte[length];
        long footerStart = stream.Length - 8 - length;
        stream.Position = footerStart; stream.ReadExactly(footer);
        var thrift = new IcebergParquetRangeThrift(footer, token).Read();
        using var properties = ReaderProperties.GetDefaultReaderProperties(); properties.SetFooterReadSize(8);
        using var reader = new FileReader(path, properties);
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        if (metadata.NumRows != file.RecordCount || stream.Length != file.FileSizeInBytes) throw new InvalidDataException("Sparse Parquet footer differs from its manifest.");
        var physical = IcebergParquetFieldMap.Read(reader, nameMapping);
        physical.ValidateSelection(requiredIds);
        var columns = physical.Roots.Keys.Where(requiredIds.Contains)
            .SelectMany(id => physical.SelectRoot(id, selectedFieldIds).Columns).ToHashSet();
        var names = physical.Roots.Values.Where(root => root.Column >= 0)
            .ToDictionary(root => root.Field.Name, root => root.Column, StringComparer.Ordinal);
        var physicalFields = physical.Roots.ToDictionary(pair => pair.Key, pair => pair.Value.Field);
        bool sameNames = NativeIcebergScan.SameFieldNames(logical, physicalFields);
        var prune = predicate is { } expression && sameNames
            ? ParquetPruning.Bind(expression, reader.Schema, names, NativeIcebergScan.ScanSchema(logical, null)) : null;
        var groups = IcebergParquetRangeThrift.List(thrift, 4);
        if (groups.Count != reader.NumRowGroups) throw new InvalidDataException("Sparse Parquet row group count disagrees with the native footer.");
        var omitted = new HashSet<int>();
        var spans = new List<IcebergByteRange> { new(0, 4) };
        for (int index = 0; index < groups.Count; index++)
        {
            token.ThrowIfCancellationRequested();
            using var rowGroup = parquet.RowGroup(index);
            bool selected = !metadataOnly && (prune is null || prune(rowGroup.MetaData));
            if (!selected) omitted.Add(index);
            var group = IcebergParquetRangeThrift.Struct(groups[index]);
            var chunks = IcebergParquetRangeThrift.List(group, 1);
            if (chunks.Count != metadata.NumColumns) throw new InvalidDataException("Sparse Parquet column count disagrees with the native footer.");
            for (int ordinal = 0; ordinal < chunks.Count; ordinal++)
            {
                var chunk = IcebergParquetRangeThrift.Struct(chunks[ordinal]);
                if (chunk.TryGetValue(1, out var external) && external is byte[] { Length: > 0 } || chunk.ContainsKey(8) || chunk.ContainsKey(9))
                    throw new NotSupportedException("Sparse reads reject external or encrypted Parquet column chunks.");
                var info = IcebergParquetRangeThrift.Struct(chunk.GetValueOrDefault(3));
                long start = IcebergParquetRangeThrift.Integer(info, 9), size = IcebergParquetRangeThrift.Integer(info, 7);
                foreach (int field in new[] { 10, 11 })
                    if (info.TryGetValue(field, out var value) && value is long offset && offset > 0) start = Math.Min(start, offset);
                if (start < 4 || size <= 0 || start > footerStart || size > footerStart - start)
                    throw new InvalidDataException("Parquet chunk is outside the pinned data region.");
                if (selected && columns.Contains(ordinal)) spans.Add(new(start, size));
            }
        }
        return new(Merge(spans), omitted);
    }

    private static IReadOnlyList<IcebergByteRange> Merge(IEnumerable<IcebergByteRange> spans)
    {
        var result = new List<IcebergByteRange>();
        foreach (var span in spans.OrderBy(span => span.Offset))
            if (result.Count > 0 && span.Offset <= result[^1].End)
                result[^1] = new(result[^1].Offset, Math.Max(result[^1].End, span.End) - result[^1].Offset);
            else result.Add(span);
        return result;
    }
}

/// <summary>Bounded Compact Thrift traversal extracts offsets unavailable through the managed Parquet API.</summary>
internal sealed class IcebergParquetRangeThrift(byte[] bytes, CancellationToken token)
{
    private int offset, nodes;
    internal Dictionary<int, object?> Read()
    {
        var result = ReadStruct(0);
        if (offset != bytes.Length) throw Bad();
        return result;
    }
    internal static Dictionary<int, object?> Struct(object? value) => value as Dictionary<int, object?> ?? throw Bad();
    internal static List<object?> List(Dictionary<int, object?> value, int field) => value.GetValueOrDefault(field) as List<object?> ?? throw Bad();
    internal static long Integer(Dictionary<int, object?> value, int field) => value.GetValueOrDefault(field) is long number ? number : throw Bad();
    private Dictionary<int, object?> ReadStruct(int depth)
    {
        if (depth > 32) throw Bad();
        var result = new Dictionary<int, object?>();
        int previous = 0;
        while (true)
        {
            int header = Byte();
            if (header == 0) return result;
            int delta = header >> 4;
            long field = delta == 0 ? Signed() : previous + delta;
            if (field is <= 0 or > 4096) throw Bad();
            previous = (int)field;
            if (!result.TryAdd(previous, Value(header & 15, depth + 1, false))) throw Bad();
        }
    }
    private object? Value(int type, int depth, bool collection)
    {
        if (++nodes > 100_000 || depth > 32) throw Bad();
        if ((nodes & 255) == 0) token.ThrowIfCancellationRequested();
        switch (type)
        {
            case 1: case 2:
                if (!collection) return type == 1;
                return Byte() switch { 1 => true, 2 => false, _ => throw Bad() };
            case 3: return (long)(sbyte)Byte();
            case 4: case 5: case 6: return Signed();
            case 7: return Take(8);
            case 8: return Take(Count());
            case 9: case 10:
                int header = Byte(), count = header >> 4;
                if (count == 15) count = Count();
                if (count > 100_000 || count > bytes.Length - offset) throw Bad();
                var list = new List<object?>(count);
                for (int i = 0; i < count; i++) list.Add(Value(header & 15, depth + 1, true));
                return list;
            case 11:
                int pairs = Count();
                if (pairs == 0) return new List<object?>();
                int pairType = Byte(); var entries = new List<object?>();
                for (int i = 0; i < pairs; i++) { entries.Add(Value(pairType >> 4, depth + 1, true)); entries.Add(Value(pairType & 15, depth + 1, true)); }
                return entries;
            case 12: return ReadStruct(depth + 1);
            default: throw Bad();
        }
    }
    private int Count()
    {
        ulong count = Unsigned();
        if (count > 16 << 20 || count > (ulong)(bytes.Length - offset)) throw Bad();
        return (int)count;
    }
    private long Signed() { ulong value = Unsigned(); return (long)(value >> 1) ^ -((long)value & 1); }
    private ulong Unsigned()
    {
        ulong result = 0;
        for (int shift = 0; shift < 64; shift += 7)
        {
            int value = Byte(); if (shift == 63 && value > 1) throw Bad();
            result |= (ulong)(value & 127) << shift;
            if ((value & 128) == 0) return result;
        }
        throw Bad();
    }
    private byte Byte() { if (offset >= bytes.Length) throw Bad(); return bytes[offset++]; }
    private byte[] Take(int count)
    {
        if (count < 0 || count > bytes.Length - offset) throw Bad();
        var result = bytes.AsSpan(offset, count).ToArray(); offset += count; return result;
    }
    private static InvalidDataException Bad() => new("Malformed or unsupported sparse Parquet Compact Thrift footer.");
}
