using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>Bind normalized creation fields directly into spec zero, before staging any data.</summary>
internal static class IcebergInitialPartitionSpec
{
    internal static JsonArray Bind(IcebergSchema schema, IcebergPartitionChange[] fields)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        var transforms = new HashSet<(int, string)>();
        var result = new JsonArray();
        foreach (var change in fields)
        {
            if (change.Op != "add" || change.Transform is null or "void" || !names.Add(change.Name))
                throw new ArgumentException("Initial partitions require distinct, named transforms.");
            var source = IcebergPartitionEvolution.BindAddition(schema, change);
            if (!transforms.Add((source.Id, change.Transform)))
                throw new ArgumentException("The partition source and transform already exist.");
            result.Add(new JsonObject
            {
                ["source-id"] = source.Id, ["field-id"] = 1000 + result.Count,
                ["name"] = change.Name, ["transform"] = change.Transform
            });
        }
        return result;
    }

    internal static bool HasRedundantTimeFields(IcebergPartitionSpec spec)
    {
        if (spec.Fields.Count < 2) return false;
        var sources = new HashSet<int>();
        foreach (var field in spec.Fields)
            if (field.Transform is "year" or "month" or "day" or "hour" && !sources.Add(field.SourceId))
                return true;
        return false;
    }
}
