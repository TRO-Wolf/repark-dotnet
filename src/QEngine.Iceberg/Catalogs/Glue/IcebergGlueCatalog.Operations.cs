using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

public sealed partial class IcebergGlueCatalog
{
    public async IAsyncEnumerable<IcebergGlueDatabase> ListDatabasesAsync(int? maxResults = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (maxResults is <= 0 or > 100) throw new ArgumentOutOfRangeException(nameof(maxResults));
        string? next = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("Glue database pagination exceeded its limit.");
            var req = new Dictionary<string, object>();
            AddCatalogId(req);
            if (next is not null) req["NextToken"] = next;
            if (maxResults.HasValue) req["MaxResults"] = maxResults.Value;
            using var json = await InvokeAsync("AWSGlue.GetDatabases", req, retryable: true, cancellationToken).ConfigureAwait(false);
            var root = json.RootElement;
            if (root.TryGetProperty("DatabaseList", out var list) && list.ValueKind == JsonValueKind.Array)
            {
                foreach (var db in list.EnumerateArray())
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return ParseDatabase(db);
                }
            }
            next = root.TryGetProperty("NextToken", out var tok) && tok.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(tok.GetString())
                ? tok.GetString() : null;
            if (next is null) break;
            if (!seen.Add(next)) throw new InvalidDataException("Glue database pagination repeated a token.");
        }
    }

    public async ValueTask<IcebergGlueDatabase> GetDatabaseAsync(string databaseName, CancellationToken cancellationToken = default)
    {
        ValidateName(databaseName, nameof(databaseName));
        var req = new Dictionary<string, object> { ["Name"] = databaseName };
        AddCatalogId(req);
        using var json = await InvokeAsync("AWSGlue.GetDatabase", req, retryable: true, cancellationToken).ConfigureAwait(false);
        if (!json.RootElement.TryGetProperty("Database", out var db) || db.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException("Glue GetDatabase response is missing Database.");
        return ParseDatabase(db);
    }

    public async ValueTask<bool> DatabaseExistsAsync(string databaseName, CancellationToken cancellationToken = default)
    {
        try { _ = await GetDatabaseAsync(databaseName, cancellationToken).ConfigureAwait(false); return true; }
        catch (KeyNotFoundException) { return false; }
    }

    public async Task CreateDatabaseAsync(string databaseName, string? locationUri = null, string? description = null,
        IReadOnlyDictionary<string, string>? parameters = null, CancellationToken cancellationToken = default)
    {
        ValidateName(databaseName, nameof(databaseName));
        var input = new Dictionary<string, object> { ["Name"] = databaseName };
        if (locationUri is not null) input["LocationUri"] = locationUri;
        if (description is not null) input["Description"] = description;
        if (parameters is { Count: > 0 }) input["Parameters"] = parameters;
        var req = new Dictionary<string, object> { ["DatabaseInput"] = input };
        AddCatalogId(req);
        using var _ = await InvokeAsync("AWSGlue.CreateDatabase", req, retryable: false, cancellationToken).ConfigureAwait(false);
    }

    private static readonly HashSet<string> ReadOnlyGlueTableFields = new(StringComparer.Ordinal)
    {
        "CatalogId", "DatabaseName", "CreateTime", "UpdateTime", "CreatedBy",
        "IsRegisteredWithLakeFormation", "VersionId", "IsMultiDialectView",
        "IsMaterializedViewRefreshable", "Status"
    };

    private static readonly HashSet<string> ReadOnlyGlueDatabaseFields = new(StringComparer.Ordinal)
    {
        "CatalogId", "CreateTime", "VersionId"
    };

    public async Task UpdateDatabaseAsync(string databaseName, string? locationUri = null, string? description = null,
        IReadOnlyDictionary<string, string>? parameters = null, CancellationToken cancellationToken = default)
    {
        ValidateName(databaseName, nameof(databaseName));
        JsonObject inputObj;
        try
        {
            var existing = await GetDatabaseAsync(databaseName, cancellationToken).ConfigureAwait(false);
            inputObj = existing.RawDatabaseJson is not null && JsonNode.Parse(existing.RawDatabaseJson) is JsonObject parsed
                ? parsed : new JsonObject();
            foreach (string ro in ReadOnlyGlueDatabaseFields) inputObj.Remove(ro);
        }
        catch (KeyNotFoundException)
        {
            inputObj = new JsonObject();
        }
        inputObj["Name"] = databaseName;
        if (locationUri is not null) inputObj["LocationUri"] = locationUri;
        if (description is not null) inputObj["Description"] = description;
        if (parameters is { Count: > 0 })
        {
            var pObj = new JsonObject();
            foreach (var kv in parameters) pObj[kv.Key] = kv.Value;
            inputObj["Parameters"] = pObj;
        }
        var req = new Dictionary<string, object> { ["Name"] = databaseName, ["DatabaseInput"] = inputObj };
        AddCatalogId(req);
        using var _ = await InvokeAsync("AWSGlue.UpdateDatabase", req, retryable: false, cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteDatabaseAsync(string databaseName, CancellationToken cancellationToken = default)
    {
        ValidateName(databaseName, nameof(databaseName));
        var req = new Dictionary<string, object> { ["Name"] = databaseName };
        AddCatalogId(req);
        using var _ = await InvokeAsync("AWSGlue.DeleteDatabase", req, retryable: false, cancellationToken).ConfigureAwait(false);
    }

    public async IAsyncEnumerable<IcebergGlueTableSummary> ListTablesAsync(string databaseName, bool icebergOnly = true,
        int? maxResults = null, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ValidateName(databaseName, nameof(databaseName));
        if (maxResults is <= 0 or > 100) throw new ArgumentOutOfRangeException(nameof(maxResults));
        string? next = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("Glue table pagination exceeded its limit.");
            var req = new Dictionary<string, object> { ["DatabaseName"] = databaseName };
            AddCatalogId(req);
            if (next is not null) req["NextToken"] = next;
            if (maxResults.HasValue) req["MaxResults"] = maxResults.Value;
            using var json = await InvokeAsync("AWSGlue.GetTables", req, retryable: true, cancellationToken).ConfigureAwait(false);
            var root = json.RootElement;
            if (root.TryGetProperty("TableList", out var list) && list.ValueKind == JsonValueKind.Array)
            {
                foreach (var tbl in list.EnumerateArray())
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var summary = ParseTableSummary(databaseName, tbl);
                    if (icebergOnly && (!summary.Parameters.TryGetValue("table_type", out string? t) ||
                        !string.Equals(t, "ICEBERG", StringComparison.OrdinalIgnoreCase)))
                        continue;
                    yield return summary;
                }
            }
            next = root.TryGetProperty("NextToken", out var tok) && tok.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(tok.GetString())
                ? tok.GetString() : null;
            if (next is null) break;
            if (!seen.Add(next)) throw new InvalidDataException("Glue table pagination repeated a token.");
        }
    }

    public async ValueTask<bool> TableExistsAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        try { _ = await LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false); return true; }
        catch (KeyNotFoundException) { return false; }
    }

    public async ValueTask<IReadOnlyList<IcebergGlueTableVersion>> GetTableVersionsAsync(IReadOnlyList<string> identifier,
        int maxResults = 25, CancellationToken cancellationToken = default) =>
        (await GetTableVersionsPageAsync(identifier, maxResults, nextToken: null, cancellationToken).ConfigureAwait(false)).Versions;

    public async IAsyncEnumerable<IcebergGlueTableVersion> ListTableVersionsAsync(IReadOnlyList<string> identifier,
        int? maxResults = null, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        int pageSize = maxResults ?? 100;
        if (pageSize is <= 0 or > 100) throw new ArgumentOutOfRangeException(nameof(maxResults));
        string? next = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("Glue table version pagination exceeded its limit.");
            var (versions, nextToken) = await GetTableVersionsPageAsync(identifier, pageSize, next, cancellationToken).ConfigureAwait(false);
            foreach (var version in versions)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return version;
            }
            if (nextToken is null) break;
            if (!seen.Add(nextToken)) throw new InvalidDataException("Glue table version pagination repeated a token.");
            next = nextToken;
        }
    }

    private async ValueTask<(IReadOnlyList<IcebergGlueTableVersion> Versions, string? NextToken)> GetTableVersionsPageAsync(
        IReadOnlyList<string> identifier, int maxResults, string? nextToken, CancellationToken cancellationToken)
    {
        ValidateTableIdentifier(identifier);
        if (maxResults is <= 0 or > 100) throw new ArgumentOutOfRangeException(nameof(maxResults));
        var req = new Dictionary<string, object>
        {
            ["DatabaseName"] = identifier[0],
            ["TableName"] = identifier[1],
            ["MaxResults"] = maxResults
        };
        AddCatalogId(req);
        if (nextToken is not null) req["NextToken"] = nextToken;
        using var json = await InvokeAsync("AWSGlue.GetTableVersions", req, retryable: true, cancellationToken).ConfigureAwait(false);
        var root = json.RootElement;
        var versions = new List<IcebergGlueTableVersion>();
        if (root.TryGetProperty("TableVersions", out var list) && list.ValueKind == JsonValueKind.Array)
        {
            foreach (var entry in list.EnumerateArray())
            {
                string? versionId = entry.TryGetProperty("VersionId", out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;
                if (string.IsNullOrEmpty(versionId) || !entry.TryGetProperty("Table", out var tbl) || tbl.ValueKind != JsonValueKind.Object) continue;
                var parameters = ReadParameters(tbl);
                parameters.TryGetValue("metadata_location", out string? loc);
                versions.Add(new(versionId, loc, parameters));
            }
        }
        string? next = root.TryGetProperty("NextToken", out var tok) && tok.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(tok.GetString())
            ? tok.GetString() : null;
        return (versions, next);
    }

    public static IcebergTableMetadata CreateInitialMetadata(string location, string schemaJson,
        IcebergPartitionChange[]? initialPartition = null, int formatVersion = 2,
        IReadOnlyDictionary<string, string>? properties = null) =>
        IcebergSnapshotCommit.InitialMetadata(location, schemaJson, initialPartition, formatVersion, properties);

    public async ValueTask<IcebergGlueTableRecord> CreateTableAsync(IReadOnlyList<string> identifier,
        IcebergTableMetadata initialMetadata, string metadataLocation, IcebergS3FileIO? writerStorage = null,
        IReadOnlyDictionary<string, string>? extraParameters = null, CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        ArgumentNullException.ThrowIfNull(initialMetadata);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadataLocation);
        if (writerStorage is not null)
        {
            byte[] metaBytes = JsonSerializer.SerializeToUtf8Bytes(initialMetadata.RawJson);
            _ = await writerStorage.PutBytesAsync(metadataLocation, metaBytes, "application/json", ifNoneMatch: true, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        var parameters = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var kv in initialMetadata.Properties) parameters[kv.Key] = kv.Value;
        if (extraParameters is not null)
            foreach (var kv in extraParameters) parameters[kv.Key] = kv.Value;
        parameters["table_type"] = "ICEBERG";
        parameters["metadata_location"] = metadataLocation;
        parameters["format-version"] = initialMetadata.FormatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var tableInput = BuildTableInput(identifier[1], initialMetadata, parameters);
        var req = new Dictionary<string, object> { ["DatabaseName"] = identifier[0], ["TableInput"] = tableInput };
        AddCatalogId(req);
        using var resp = await InvokeAsync("AWSGlue.CreateTable", req,
            retryable: false, cancellationToken).ConfigureAwait(false);
        return await LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IcebergGlueTableRecord> CommitMetadataAsync(IReadOnlyList<string> identifier,
        IcebergGlueTableRecord prior, IcebergTableMetadata updatedMetadata, string newMetadataLocation,
        IcebergS3FileIO? writerStorage = null, bool skipArchive = false, CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        ArgumentNullException.ThrowIfNull(prior);
        ArgumentNullException.ThrowIfNull(updatedMetadata);
        ArgumentException.ThrowIfNullOrWhiteSpace(newMetadataLocation);
        if (string.IsNullOrEmpty(prior.VersionId))
            throw new IcebergConflictException("Glue conditional commit requires a pinned VersionId.");
        if (updatedMetadata.TableUuid != prior.Table.Metadata.TableUuid)
            throw new IcebergConflictException("Updated metadata table UUID differs from pinned Glue table.");
        if (writerStorage is not null)
        {
            updatedMetadata = EnsureMetadataLogAndTimestamp(prior.Table, updatedMetadata, options.Clock.GetUtcNow().ToUnixTimeMilliseconds());
            byte[] metaBytes = JsonSerializer.SerializeToUtf8Bytes(updatedMetadata.RawJson);
            _ = await writerStorage.PutBytesAsync(newMetadataLocation, metaBytes, "application/json", ifNoneMatch: true, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        var parameters = new Dictionary<string, string>(prior.Parameters, StringComparer.Ordinal);
        foreach (var kv in updatedMetadata.Properties) parameters[kv.Key] = kv.Value;
        parameters["table_type"] = "ICEBERG";
        parameters["metadata_location"] = newMetadataLocation;
        parameters["previous_metadata_location"] = prior.Table.MetadataLocation;
        parameters["format-version"] = updatedMetadata.FormatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var tableInput = BuildTableInput(identifier[1], updatedMetadata, parameters, prior);
        var req = new Dictionary<string, object>
        {
            ["DatabaseName"] = identifier[0],
            ["VersionId"] = prior.VersionId,
            ["SkipArchive"] = skipArchive,
            ["TableInput"] = tableInput
        };
        AddCatalogId(req);
        using var resp = await InvokeAsync("AWSGlue.UpdateTable", req, retryable: false, cancellationToken).ConfigureAwait(false);
        return await LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteTableAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        var req = new Dictionary<string, object> { ["DatabaseName"] = identifier[0], ["Name"] = identifier[1] };
        AddCatalogId(req);
        using var _ = await InvokeAsync("AWSGlue.DeleteTable", req,
            retryable: false, cancellationToken).ConfigureAwait(false);
    }

    public async Task RenameTableAsync(IReadOnlyList<string> source, IReadOnlyList<string> destination,
        CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(source);
        ValidateTableIdentifier(destination);
        if (source[0] == destination[0] && source[1] == destination[1])
            throw new IcebergConflictException($"Source and destination Glue table names are identical ('{source[0]}.{source[1]}').");
        var prior = await LoadTableRecordAsync(source, cancellationToken).ConfigureAwait(false);
        if (!await DatabaseExistsAsync(destination[0], cancellationToken).ConfigureAwait(false))
            throw new KeyNotFoundException($"Glue destination database '{destination[0]}' does not exist.");
        if (await TableExistsAsync(destination, cancellationToken).ConfigureAwait(false))
            throw new IcebergConflictException($"Glue destination table '{destination[0]}.{destination[1]}' already exists.");
        var tableInput = BuildTableInput(destination[1], prior.Table.Metadata, prior.Parameters, prior);
        var createReq = new Dictionary<string, object>
        {
            ["DatabaseName"] = destination[0],
            ["TableInput"] = tableInput
        };
        AddCatalogId(createReq);
        using (await InvokeAsync("AWSGlue.CreateTable", createReq, retryable: false, cancellationToken).ConfigureAwait(false)) { }
        try
        {
            await DeleteTableAsync(source, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            try { await DeleteTableAsync(destination, CancellationToken.None).ConfigureAwait(false); }
            catch { }
            throw;
        }
    }

    public async ValueTask<bool> ReconcileCommitAsync(IReadOnlyList<string> identifier, string expectedTableUuid,
        string expectedMetadataLocation, long? expectedSnapshotId = null, CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedTableUuid);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedMetadataLocation);
        var current = await LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
        if (current.Table.Metadata.TableUuid != expectedTableUuid)
            throw new IcebergConflictException("Glue table UUID changed during commit reconciliation.");
        if (current.Table.MetadataLocation == expectedMetadataLocation)
            return !expectedSnapshotId.HasValue || current.Table.Metadata.CurrentSnapshotId == expectedSnapshotId;
        if (current.Table.Metadata.MetadataLog.Any(entry => entry.MetadataFile == expectedMetadataLocation))
            return true;
        if (expectedSnapshotId.HasValue &&
            new IcebergInspection(current.Table.Metadata).InspectSnapshot(expectedSnapshotId.Value).Snapshot?.IsCurrentAncestor == true)
            return true;
        string? next = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages)
                throw new IcebergCommitUnknownException(Guid.Empty, new InvalidDataException("Glue table version history was truncated before locating the commit."));
            var (versions, nextToken) = await GetTableVersionsPageAsync(identifier, 100, next, cancellationToken).ConfigureAwait(false);
            if (versions.Any(v => v.MetadataLocation == expectedMetadataLocation))
                return true;
            if (nextToken is null) return false;
            if (!seen.Add(nextToken))
                throw new IcebergCommitUnknownException(Guid.Empty, new InvalidDataException("Glue table version pagination repeated a token."));
            next = nextToken;
        }
    }

    private static IcebergTableMetadata EnsureMetadataLogAndTimestamp(IcebergTable prior, IcebergTableMetadata updated, long nowMs)
    {
        long priorTs = prior.Metadata.LastUpdatedMs;
        bool hasPriorInLog = updated.MetadataLog.Count > 0 &&
            string.Equals(updated.MetadataLog[^1].MetadataFile, prior.MetadataLocation, StringComparison.Ordinal);
        bool tsOk = updated.LastUpdatedMs > priorTs;
        if (hasPriorInLog && tsOk) return updated;

        var root = JsonNode.Parse(updated.RawJson.GetRawText())!.AsObject();
        long nextTs = Math.Max(Math.Max(nowMs, updated.LastUpdatedMs), priorTs + 1);
        root["last-updated-ms"] = nextTs;

        if (!hasPriorInLog)
        {
            int maxPrev = 100;
            if (updated.Properties.TryGetValue("write.metadata.previous-versions-max", out string? maxStr) &&
                int.TryParse(maxStr, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int parsedMax))
                maxPrev = Math.Max(0, parsedMax);
            var logEntries = updated.MetadataLog.ToList();
            logEntries.Add(new IcebergMetadataLogEntry(priorTs, prior.MetadataLocation));
            if (maxPrev == 0) logEntries.Clear();
            else if (logEntries.Count > maxPrev) logEntries.RemoveRange(0, logEntries.Count - maxPrev);
            var logArr = new JsonArray();
            foreach (var entry in logEntries)
                logArr.Add(new JsonObject { ["timestamp-ms"] = entry.TimestampMs, ["metadata-file"] = entry.MetadataFile });
            root["metadata-log"] = logArr;
        }
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    private static JsonObject BuildTableInput(string tableName, IcebergTableMetadata metadata,
        IReadOnlyDictionary<string, string> parameters, IcebergGlueTableRecord? prior = null)
    {
        JsonObject tableInput = prior?.RawTableJson is not null && JsonNode.Parse(prior.RawTableJson) is JsonObject existing
            ? existing : new JsonObject();
        foreach (string ro in ReadOnlyGlueTableFields) tableInput.Remove(ro);

        var columnsArr = new JsonArray();
        foreach (var f in metadata.CurrentSchema.Fields)
        {
            var col = new JsonObject
            {
                ["Name"] = f.Name,
                ["Type"] = GlueTypeString(f.Type),
                ["Parameters"] = new JsonObject
                {
                    ["iceberg.field.id"] = f.Id.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    ["iceberg.field.optional"] = f.Required ? "false" : "true",
                    ["iceberg.field.current"] = "true"
                }
            };
            if (f.Doc is not null) col["Comment"] = f.Doc;
            columnsArr.Add(col);
        }

        var sd = tableInput["StorageDescriptor"] as JsonObject ?? new JsonObject();
        sd["Location"] = metadata.Location;
        sd["Columns"] = columnsArr;
        if (prior?.InputFormat is not null && !sd.ContainsKey("InputFormat")) sd["InputFormat"] = prior.InputFormat;
        if (prior?.OutputFormat is not null && !sd.ContainsKey("OutputFormat")) sd["OutputFormat"] = prior.OutputFormat;
        if (prior?.SerdeInfoJson is not null && !sd.ContainsKey("SerdeInfo")) sd["SerdeInfo"] = JsonNode.Parse(prior.SerdeInfoJson)!;
        if (prior?.StorageDescriptorParametersJson is not null && !sd.ContainsKey("Parameters"))
            sd["Parameters"] = JsonNode.Parse(prior.StorageDescriptorParametersJson)!;
        tableInput["StorageDescriptor"] = sd;

        var paramsObj = new JsonObject();
        foreach (var kv in parameters) paramsObj[kv.Key] = kv.Value;
        tableInput["Name"] = tableName;
        tableInput["TableType"] = prior?.TableType ?? tableInput["TableType"]?.GetValue<string>() ?? "EXTERNAL_TABLE";
        tableInput["Parameters"] = paramsObj;
        if (metadata.Properties.TryGetValue("comment", out string? comment) && !string.IsNullOrEmpty(comment))
            tableInput["Description"] = comment;
        else if (prior?.Description is not null && !tableInput.ContainsKey("Description"))
            tableInput["Description"] = prior.Description;
        if (prior?.Owner is not null && !tableInput.ContainsKey("Owner")) tableInput["Owner"] = prior.Owner;
        if (prior?.Retention is not null && !tableInput.ContainsKey("Retention")) tableInput["Retention"] = prior.Retention.Value;
        if (prior?.PartitionKeysJson is not null && !tableInput.ContainsKey("PartitionKeys"))
            tableInput["PartitionKeys"] = JsonNode.Parse(prior.PartitionKeysJson)!;
        return tableInput;
    }

    internal static string GlueTypeString(IcebergType type) => type switch
    {
        IcebergPrimitiveType p when p.Precision.HasValue => $"decimal({p.Precision.Value},{p.Scale!.Value})",
        IcebergPrimitiveType p when p.Length.HasValue => "binary",
        IcebergPrimitiveType p => p.Name switch
        {
            "boolean" => "boolean",
            "int" => "int",
            "long" => "bigint",
            "float" => "float",
            "double" => "double",
            "date" => "date",
            "time" => "string",
            "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns" => "timestamp",
            "string" or "uuid" or "unknown" => "string",
            "binary" or "variant" or "geometry" or "geography" => "binary",
            _ => "string"
        },
        IcebergStructType s => $"struct<{string.Join(',', s.Fields.Select(f => $"{f.Name}:{GlueTypeString(f.Type)}"))}>",
        IcebergListType l => $"array<{GlueTypeString(l.ElementType)}>",
        IcebergMapType m => $"map<{GlueTypeString(m.KeyType)},{GlueTypeString(m.ValueType)}>",
        _ => "string"
    };

    private static IcebergGlueDatabase ParseDatabase(JsonElement db)
    {
        if (!db.TryGetProperty("Name", out var nameEl) || nameEl.ValueKind != JsonValueKind.String || string.IsNullOrEmpty(nameEl.GetString()))
            throw new InvalidDataException("Glue database entry is missing Name.");
        string? location = db.TryGetProperty("LocationUri", out var loc) && loc.ValueKind == JsonValueKind.String ? loc.GetString() : null;
        string? description = db.TryGetProperty("Description", out var desc) && desc.ValueKind == JsonValueKind.String ? desc.GetString() : null;
        return new(nameEl.GetString()!, location, description, ReadParameters(db)) { RawDatabaseJson = db.GetRawText() };
    }

    private static IcebergGlueTableSummary ParseTableSummary(string databaseName, JsonElement tbl)
    {
        if (!tbl.TryGetProperty("Name", out var nameEl) || nameEl.ValueKind != JsonValueKind.String || string.IsNullOrEmpty(nameEl.GetString()))
            throw new InvalidDataException("Glue table entry is missing Name.");
        string? versionId = tbl.TryGetProperty("VersionId", out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;
        string? tableType = tbl.TryGetProperty("TableType", out var tt) && tt.ValueKind == JsonValueKind.String ? tt.GetString() : null;
        var parameters = ReadParameters(tbl);
        parameters.TryGetValue("metadata_location", out string? loc);
        return new(databaseName, nameEl.GetString()!, versionId, loc, tableType, parameters);
    }
}
