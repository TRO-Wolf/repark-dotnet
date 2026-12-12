using System.Text.Json;
using ParquetSharp.Arrow;

namespace QEngine;

public static partial class QueryEngine
{
    /// <summary>Decide which groups can be omitted using only pinned Parquet footers.</summary>
    public static int[][] PlanParquetGroups(JsonElement files, CancellationToken token)
    {
        var result = new List<int[]>();
        foreach (var file in files.EnumerateArray())
        {
            token.ThrowIfCancellationRequested();
            var path = file.GetProperty("path").GetString() ?? throw new ArgumentException("Missing Parquet path.");
            using var reader = new FileReader(path);
            var schema = reader.Schema;
            var manifest = reader.SchemaManifest;
            var physical = schema.FieldsList.Select((field, index) => (field.Name, manifest.SchemaField(index).ColumnIndex))
                .Where(pair => pair.ColumnIndex >= 0)
                .ToDictionary(pair => pair.Name, pair => pair.ColumnIndex, StringComparer.Ordinal);
            var prune = ParquetPruning.Bind(file.GetProperty("predicate"), schema, physical);
            var omitted = new List<int>();
            if (prune is not null)
            {
                using var parquet = reader.ParquetReader;
                for (var i = 0; i < reader.NumRowGroups; i++)
                {
                    token.ThrowIfCancellationRequested();
                    using var group = parquet.RowGroup(i);
                    if (!prune(group.MetaData)) omitted.Add(i);
                }
            }
            result.Add(omitted.ToArray());
        }
        return result.ToArray();
    }
}
