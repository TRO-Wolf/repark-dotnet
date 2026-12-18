using System.Runtime.CompilerServices;
using System.Text.Json;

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
            var req = new Dictionary<string, object> { ["CatalogId"] = CatalogId };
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
        using var json = await InvokeAsync("AWSGlue.GetDatabase",
            new { CatalogId, Name = databaseName }, retryable: true, cancellationToken).ConfigureAwait(false);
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
        using var _ = await InvokeAsync("AWSGlue.CreateDatabase",
            new { CatalogId, DatabaseInput = input }, retryable: false, cancellationToken).ConfigureAwait(false);
    }

    public async Task UpdateDatabaseAsync(string databaseName, string? locationUri = null, string? description = null,
        IReadOnlyDictionary<string, string>? parameters = null, CancellationToken cancellationToken = default)
    {
        ValidateName(databaseName, nameof(databaseName));
        var input = new Dictionary<string, object> { ["Name"] = databaseName };
        if (locationUri is not null) input["LocationUri"] = locationUri;
        if (description is not null) input["Description"] = description;
        if (parameters is { Count: > 0 }) input["Parameters"] = parameters;
        using var _ = await InvokeAsync("AWSGlue.UpdateDatabase",
            new { CatalogId, Name = databaseName, DatabaseInput = input }, retryable: false, cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteDatabaseAsync(string databaseName, CancellationToken cancellationToken = default)
    {
        ValidateName(databaseName, nameof(databaseName));
        using var _ = await InvokeAsync("AWSGlue.DeleteDatabase",
            new { CatalogId, Name = databaseName }, retryable: false, cancellationToken).ConfigureAwait(false);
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
            var req = new Dictionary<string, object> { ["CatalogId"] = CatalogId, ["DatabaseName"] = databaseName };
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
        int maxResults = 25, CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        if (maxResults is <= 0 or > 100) throw new ArgumentOutOfRangeException(nameof(maxResults));
        using var json = await InvokeAsync("AWSGlue.GetTableVersions",
            new { CatalogId, DatabaseName = identifier[0], TableName = identifier[1], MaxResults = maxResults },
            retryable: true, cancellationToken).ConfigureAwait(false);
        var versions = new List<IcebergGlueTableVersion>();
        if (json.RootElement.TryGetProperty("TableVersions", out var list) && list.ValueKind == JsonValueKind.Array)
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
        return versions;
    }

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
        if (extraParameters is not null)
            foreach (var kv in extraParameters) parameters[kv.Key] = kv.Value;
        parameters["table_type"] = "ICEBERG";
        parameters["metadata_location"] = metadataLocation;
        parameters["format-version"] = initialMetadata.FormatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var tableInput = BuildTableInput(identifier[1], initialMetadata, parameters);
        using var resp = await InvokeAsync("AWSGlue.CreateTable",
            new { CatalogId, DatabaseName = identifier[0], TableInput = tableInput },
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
            byte[] metaBytes = JsonSerializer.SerializeToUtf8Bytes(updatedMetadata.RawJson);
            _ = await writerStorage.PutBytesAsync(newMetadataLocation, metaBytes, "application/json", ifNoneMatch: true, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        var parameters = new Dictionary<string, string>(prior.Parameters, StringComparer.Ordinal)
        {
            ["table_type"] = "ICEBERG",
            ["metadata_location"] = newMetadataLocation,
            ["previous_metadata_location"] = prior.Table.MetadataLocation,
            ["format-version"] = updatedMetadata.FormatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture)
        };
        var tableInput = BuildTableInput(identifier[1], updatedMetadata, parameters);
        using var resp = await InvokeAsync("AWSGlue.UpdateTable",
            new
            {
                CatalogId,
                DatabaseName = identifier[0],
                VersionId = prior.VersionId,
                SkipArchive = skipArchive,
                TableInput = tableInput
            }, retryable: false, cancellationToken).ConfigureAwait(false);
        return await LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteTableAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        using var _ = await InvokeAsync("AWSGlue.DeleteTable",
            new { CatalogId, DatabaseName = identifier[0], Name = identifier[1] },
            retryable: false, cancellationToken).ConfigureAwait(false);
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
        var versions = await GetTableVersionsAsync(identifier, 25, cancellationToken).ConfigureAwait(false);
        return versions.Any(v => v.MetadataLocation == expectedMetadataLocation);
    }

    private static Dictionary<string, object> BuildTableInput(string tableName, IcebergTableMetadata metadata,
        IReadOnlyDictionary<string, string> parameters) => new()
    {
        ["Name"] = tableName,
        ["TableType"] = "EXTERNAL_TABLE",
        ["Parameters"] = parameters,
        ["StorageDescriptor"] = new Dictionary<string, object>
        {
            ["Location"] = metadata.Location,
            ["Columns"] = metadata.CurrentSchema.Fields.Select(f => new Dictionary<string, object?>
            {
                ["Name"] = f.Name,
                ["Type"] = GlueTypeString(f.Type),
                ["Comment"] = f.Doc
            }).ToArray()
        }
    };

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
            "timestamp" or "timestamptz" => "timestamp",
            "timestamp_ns" or "timestamptz_ns" => "timestamp_ns",
            "string" or "uuid" => "string",
            "binary" or "variant" or "geometry" or "geography" => "binary",
            "unknown" => "void",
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
        return new(nameEl.GetString()!, location, description, ReadParameters(db));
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
