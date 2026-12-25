using System.Text.Json.Nodes;

namespace RePark.Cli;

/// <summary>One catalog registered in the client session, with the settings the client sends on every request.</summary>
internal sealed class SqlCatalog
{
    private readonly JsonObject settings;
    private readonly HashSet<string> writeNamespaces;

    public SqlCatalog(string alias, JsonObject entry)
    {
        Alias = alias;
        settings = entry["settings"] as JsonObject ?? throw new ArgumentException($"Catalog '{alias}' has no settings.");
        writeNamespaces = (entry["writeNamespaces"] as JsonArray ?? [])
            .Select(node => node?.GetValue<string>() ?? throw new ArgumentException("Invalid write namespace."))
            .ToHashSet(StringComparer.Ordinal);
        InWorkerEnvironment = entry["inWorkerEnv"]?.GetValue<bool>() ?? false;
        if (!IsRemote && settings["root"]?.GetValue<string>() is not { } root)
            throw new ArgumentException($"Catalog '{alias}' needs a root or remote settings.");
    }

    public string Alias { get; }
    public bool IsRemote => settings["remote"] is JsonObject;
    public bool InWorkerEnvironment { get; }
    public bool HasWriteGrants => writeNamespaces.Count > 0;
    public IEnumerable<string> WriteGrants => writeNamespaces.Order(StringComparer.Ordinal);
    public string? Root => settings["root"]?.GetValue<string>();
    public string? LogicalPrefix => settings["logicalPrefix"]?.GetValue<string>();
    public JsonObject? Remote => settings["remote"] as JsonObject;

    /// <summary>The source path for a pinned scan: the warehouse directory, or the session's scratch directory for remote tables.</summary>
    public string ScanSource(string tempDirectory) =>
        IsRemote ? tempDirectory : Path.GetFullPath(Path.Combine(Root!, "warehouse"));

    public JsonObject ReadSettings() => (JsonObject)settings.DeepClone();

    public JsonObject WriteSettings(string ns)
    {
        if (!writeNamespaces.Contains("*") && !writeNamespaces.Contains(ns))
            throw SqlStatementException.Denied($"Iceberg namespace {SqlStatementLexer.Repr(ns)} is read-only");
        return IsRemote
            ? new JsonObject { ["remote"] = Remote!.DeepClone(), ["writeNamespaces"] = new JsonArray(ns) }
            : new JsonObject { ["root"] = Root, ["catalog"] = settings["catalog"]?.DeepClone(), ["writeNamespaces"] = new JsonArray(ns) };
    }

    /// <summary>Row mutations need a local target or a writable REST, Glue or S3 Tables catalog on unremapped S3.</summary>
    public JsonObject MergeWriteSettings(string ns)
    {
        var result = WriteSettings(ns);
        if (Remote is { } remote)
        {
            var storage = remote["storage"] as JsonObject;
            bool hasCatalog = (!string.IsNullOrEmpty(remote["uri"]?.ToString()) && !string.IsNullOrEmpty(remote["warehouse"]?.ToString()))
                || !string.IsNullOrEmpty(remote["glueCatalogId"]?.ToString())
                || !string.IsNullOrEmpty(remote["s3TableBucketArn"]?.ToString());
            if (!hasCatalog || storage is null || storage["kind"]?.GetValue<string>() != "s3"
                || storage["logicalPrefix"] is not null || storage["storagePrefix"] is not null)
                throw SqlStatementException.Unsupported(
                    "Iceberg row mutations require a local target or a writable REST, Glue or S3 Tables target on native S3");
        }
        return result;
    }
}

/// <summary>The client session a statement runs against. The client applies any changes the response reports.</summary>
internal sealed class SqlSession
{
    private readonly Dictionary<string, SqlCatalog> catalogs = new(StringComparer.Ordinal);
    private readonly JsonObject views;
    private readonly HashSet<string> streamingViews;

    public SqlSession(JsonObject request)
    {
        var session = request["session"] as JsonObject ?? throw new ArgumentException("Missing session context.");
        foreach (var node in session["catalogs"] as JsonArray ?? [])
        {
            var entry = node as JsonObject ?? throw new ArgumentException("Invalid catalog entry.");
            string alias = entry["alias"]?.GetValue<string>() ?? throw new ArgumentException("Catalog entry has no alias.");
            if (!catalogs.TryAdd(alias, new SqlCatalog(alias, entry)))
                throw new ArgumentException($"Duplicate catalog alias '{alias}'.");
        }
        CurrentCatalog = session["currentCatalog"]?.GetValue<string>();
        CurrentNamespace = (session["currentNamespace"] as JsonArray)?.Select(n => n!.GetValue<string>()).ToArray();
        string wap = session["wapBranch"]?.GetValue<string>()?.Trim() ?? "";
        WapBranch = wap.Length == 0 ? null : wap;
        DynamicOverwrite = session["partitionOverwriteMode"]?.GetValue<string>() == "dynamic";
        TempDirectory = session["tempDirectory"]?.GetValue<string>() ?? Path.GetTempPath();
        streamingViews = (session["streamingViews"] as JsonArray ?? [])
            .Select(n => n?.GetValue<string>() ?? "")
            .Where(n => n.Length > 0)
            .ToHashSet(StringComparer.Ordinal);
        var plan = request["plan"] as JsonObject ?? throw new ArgumentException("Missing statement plan.");
        if (plan["op"]?.GetValue<string>() != "sql") throw new ArgumentException("A statement plan must be a sql node.");
        Text = plan["text"]?.GetValue<string>() ?? throw new ArgumentException("Missing statement text.");
        views = plan["views"] as JsonObject ?? [];
        Bindings = request["bindings"] as JsonObject;
        Sources = request["sources"] as JsonObject ?? [];
        Options = request["options"] as JsonObject ?? [];
    }

    public string Text { get; }
    public string? CurrentCatalog { get; set; }
    public string[]? CurrentNamespace { get; set; }
    public string? WapBranch { get; }
    public bool DynamicOverwrite { get; }
    public string TempDirectory { get; }
    public JsonObject? Bindings { get; }
    public JsonObject Sources { get; }
    public JsonObject Options { get; }

    public IReadOnlyDictionary<string, SqlCatalog> Catalogs => catalogs;
    public bool HasCurrentCatalog => CurrentCatalog is not null && catalogs.ContainsKey(CurrentCatalog);
    public SqlCatalog Catalog(string alias) => catalogs[alias];

    public bool IsView(string name) => views.ContainsKey(name);
    public bool IsStreamingView(string name) => streamingViews.Contains(name);
    public IEnumerable<string> ViewNames => views.Select(view => view.Key);

    /// <summary>A view's captured plan with its shared subplans expanded, ready to embed in a source plan.</summary>
    public JsonObject ExpandView(string name)
    {
        var expansion = new JsonObject { ["plan"] = views[name]!.DeepClone() };
        if (Bindings is not null) expansion["bindings"] = Bindings.DeepClone();
        return PlanPreparation.Prepare(expansion, RequestDispatch.ParquetSourceNames(Sources));
    }

    public JsonObject ViewReference(string name) => (JsonObject)views[name]!.DeepClone();
}
