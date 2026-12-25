using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using System.Text.Json.Nodes;

namespace QEngine;

public sealed record PartitionAttribute(int Index, Field Field);

public sealed record PartitionAnalysis(Schema OutputSchema, IReadOnlyList<PartitionAttribute> RequiredColumns)
{
    public string Mode => "partitionLocal";
    public bool IsPartitionLocal => true;
}

public static partial class QueryEngine
{
    private static readonly IReadOnlyDictionary<string, string> NoSources = new Dictionary<string, string>();

    /// <summary>Binds single-input projection and filter SQL without opening a data source.</summary>
    public static PartitionAnalysis AnalyzePartition(string sql, Schema inputSchema, EngineOptions options)
    {
        ArgumentNullException.ThrowIfNull(inputSchema);
        ValidatePartitionInput(inputSchema);
        var required = new HashSet<string>(StringComparer.Ordinal);
        var plan = LowerRowLocalSelect(sql, new JsonObject { ["op"] = "partitionInput" }, true, required,
            () => required.UnionWith(inputSchema.FieldsList.Select(field => field.Name)));
        var schemaOnly = new Relation(inputSchema, _ => throw new InvalidOperationException("Analysis cannot read rows."));
        var bound = Bind(plan, NoSources, options, null, schemaOnly);
        var attributes = inputSchema.FieldsList.Select((field, index) => new PartitionAttribute(index, field))
            .Where(attribute => required.Contains(attribute.Field.Name)).ToArray();
        return new(bound.Schema, System.Array.AsReadOnly(attributes));
    }

    /// <summary>Binds the same SQL dialect against the real IPC schema on each worker.</summary>
    public static Relation BindPartition(string sql, string inputPath, EngineOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var plan = LowerRowLocalSelect(sql, new JsonObject { ["op"] = "partitionInput" }, partitionDialect: true);
        var input = Scan("input", new Dictionary<string, string> { ["input"] = inputPath }, options.BatchSize);
        ValidatePartitionInput(input.Schema);
        return Bind(plan, NoSources, options, null, input);
    }

    /// <summary>Binds a one-shot partition query. The caller owns the Arrow reader.</summary>
    public static Relation BindPartition(string sql, ArrowStreamReader reader, EngineOptions options)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(options);
        var plan = LowerRowLocalSelect(sql, new JsonObject { ["op"] = "partitionInput" }, partitionDialect: true);
        var schema = reader.Schema;
        ValidatePartitionInput(schema);
        int started = 0;
        return Bind(plan, NoSources, options, null, new(schema, Read));

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            if (Interlocked.Exchange(ref started, 1) != 0)
                throw new InvalidOperationException("An Arrow partition stream can only be read once.");
            return ReadArrowBatches(reader, options.BatchSize, token, isPipe: true);
        }
    }

    private static void ValidatePartitionInput(Schema inputSchema)
    {
        ValidateArrowInput(inputSchema);
        foreach (var field in inputSchema.FieldsList)
        {
            if (field.DataType is TimestampType { Unit: TimeUnit.Nanosecond })
                throw new NotSupportedException($"Column '{field.Name}' has nanosecond precision outside the partition timestamp contract.");
        }
    }
}
