using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine.Cli;

// CALL [catalog.]system.<procedure>(...) and OPTIMIZE.
internal sealed partial class SqlStatementExecutor
{
    private async Task CallAsync(CallStatement call)
    {
        string procedure = call.Procedure;
        string? alias = call.Catalog ?? session.CurrentCatalog;
        SqlCallValue? Arg(string name, int position) =>
            call.Named.TryGetValue(name, out var named) ? named : position < call.Positional.Count ? call.Positional[position] : null;

        async Task<(SqlCatalog Catalog, string[] Parts)> TableArgAsync()
        {
            var raw = Arg("table", 0);
            if (raw is not { Kind: SqlCallValueKind.String, Text: { } text } || text.Trim().Length == 0)
                throw SqlStatementException.Invalid($"Procedure {procedure} requires a table name string");
            var parts = text.Trim().Split('.').Select(p => p.Trim().Trim('`')).ToArray();
            if (alias is not null && !session.Catalogs.ContainsKey(parts[0])) return await ResolveCatalogAsync([alias, .. parts]);
            return await ResolveCatalogAsync(parts);
        }

        long Integer(SqlCallValue? value, string name) => value switch
        {
            { Kind: SqlCallValueKind.Integer } v => v.Integer,
            { Kind: SqlCallValueKind.String, Text: { } t } when long.TryParse(t.Trim(), NumberStyles.AllowLeadingSign,
                CultureInfo.InvariantCulture, out long parsed) => parsed,
            { Kind: SqlCallValueKind.String, Text: { } t } =>
                throw SqlStatementException.Invalid($"invalid literal for int() with base 10: {SqlStatementLexer.Repr(t)}"),
            _ => throw SqlStatementException.Invalid($"Procedure {procedure} requires an integer for {name}"),
        };

        static long Milliseconds(SqlCallValue? value) => value switch
        {
            { Kind: SqlCallValueKind.Timestamp or SqlCallValueKind.Integer } v => v.Integer,
            { Kind: SqlCallValueKind.Boolean } v => v.Boolean ? 1 : 0,
            { Kind: SqlCallValueKind.String, Text: { } t } => SqlStatementParser.IsoToEpochMs(t),
            _ => throw SqlStatementException.Invalid($"Expected a timestamp string or epoch ms integer, got {Describe(value)}"),
        };

        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        switch (procedure)
        {
            case "cache_stats":
            {
                var request = new JsonObject { ["action"] = "icebergCacheControl", ["op"] = "stats", ["options"] = session.Options.DeepClone() };
                var stats = JsonNode.Parse(await TextAsync(request))!.AsObject();
                long Stat(string key) => stats[key]?.GetValue<long>() ?? 0;
                Result(("enabled", Booleans([stats["enabled"]?.GetValue<bool>() ?? false])),
                    ("ram_entries", Longs([Stat("ramEntries")])), ("ram_bytes", Longs([Stat("ramBytes")])),
                    ("max_ram_bytes", Longs([Stat("maxRamBytes")])), ("disk_entries", Longs([Stat("diskEntries")])),
                    ("disk_bytes", Longs([Stat("diskBytes")])), ("max_disk_bytes", Longs([Stat("maxDiskBytes")])),
                    ("ram_hits", Longs([Stat("ramHits")])), ("disk_hits", Longs([Stat("diskHits")])),
                    ("misses", Longs([Stat("misses")])), ("evictions", Longs([Stat("evictions")])),
                    ("bytes_from_ram", Longs([Stat("bytesFromRam")])), ("bytes_from_disk", Longs([Stat("bytesFromDisk")])),
                    ("bytes_from_s3", Longs([Stat("bytesFromS3")])), ("s3_head_requests", Longs([Stat("s3HeadRequests")])),
                    ("s3_get_requests", Longs([Stat("s3GetRequests")])), ("catalog_requests", Longs([Stat("catalogRequests")])));
                return;
            }
            case "rewrite_data_files":
            {
                var (catalog, parts) = await TableArgAsync();
                await CompactAsync(catalog, parts);
                return;
            }
            case "expire_snapshots":
            {
                var (catalog, parts) = await TableArgAsync();
                var olderArg = Arg("older_than", 1);
                long older = olderArg is null or { Kind: SqlCallValueKind.Null } ? now : Milliseconds(olderArg);
                long retain = Integer(Arg("retain_last", 2) ?? new SqlCallValue(SqlCallValueKind.Integer, Integer: 1), "retain_last");
                var request = Request("icebergMaintenance", catalog, parts, catalog.WriteSettings(Namespace(parts)));
                request["maintenanceKind"] = "expiration";
                request["olderThanMs"] = older;
                request["retainLast"] = retain;
                request["apply"] = true;
                outcome.Invalidate.Add(parts);
                var result = JsonNode.Parse(await TextAsync(request))!.AsObject();
                Result(("deleted_data_files_count", Longs([result["deletedDataFiles"]!.GetValue<long>()])),
                    ("deleted_delete_files_count", Longs([result["deletedDeleteFiles"]!.GetValue<long>()])),
                    ("deleted_manifest_files_count", Longs([result["deletedManifestFiles"]!.GetValue<long>()])),
                    ("expired_snapshots_count", Longs([result["expiredSnapshotCount"]!.GetValue<long>()])));
                return;
            }
            case "remove_orphan_files":
            {
                var (catalog, parts) = await TableArgAsync();
                var olderArg = Arg("older_than", 1);
                long older = olderArg is null or { Kind: SqlCallValueKind.Null } ? now - 3 * 86_400_000L : Milliseconds(olderArg);
                bool dryRun = Truthy(Arg("dry_run", 2));
                var request = Request("icebergMaintenance", catalog, parts,
                    dryRun ? catalog.ReadSettings() : catalog.WriteSettings(Namespace(parts)));
                request["maintenanceKind"] = "orphans";
                request["olderThanMs"] = older;
                request["maxScannedFiles"] = 500_000;
                request["apply"] = !dryRun;
                outcome.Invalidate.Add(parts);
                var result = JsonNode.Parse(await TextAsync(request))!.AsObject();
                var candidates = result["plan"]!["candidateOrphans"]!.AsArray();
                Result(("orphan_file_location", Strings(candidates.Select(c => PythonText(c!["filePath"])))));
                return;
            }
            case "rollback_to_snapshot" or "set_current_snapshot":
            {
                var (catalog, parts) = await TableArgAsync();
                long target = procedure == "rollback_to_snapshot" ? Integer(Arg("snapshot_id", 1), "snapshot_id") : 0;
                var head = await HeadAsync(catalog, parts);
                if (procedure == "set_current_snapshot")
                {
                    var snapshotArg = Arg("snapshot_id", 1);
                    var refArg = Arg("ref", 2);
                    if (snapshotArg is not null and not { Kind: SqlCallValueKind.Null }) target = Integer(snapshotArg, "snapshot_id");
                    else if (refArg is { Kind: SqlCallValueKind.String, Text: { } refName })
                    {
                        if (head["refs"]?[refName] is not JsonObject reference)
                            throw SqlStatementException.NotFound($"Unknown Iceberg ref {SqlStatementLexer.Repr(refName)}");
                        target = reference["snapshot_id"]!.GetValue<long>();
                    }
                    else throw SqlStatementException.Invalid("set_current_snapshot requires snapshot_id or ref");
                }
                var receipt = await RefAsync(catalog, parts, head, "rollbackToSnapshot", new JsonObject
                {
                    ["snapshotId"] = target, ["branch"] = "main", ["requireAncestor"] = procedure == "rollback_to_snapshot",
                });
                Result(("previous_snapshot_id", Longs([head["snapshot_id"]?.GetValue<long?>()])),
                    ("current_snapshot_id", Longs([receipt["snapshotId"]?.GetValue<long?>()])));
                return;
            }
            case "rollback_to_timestamp":
            {
                var (catalog, parts) = await TableArgAsync();
                long timestamp = Milliseconds(Arg("timestamp", 1));
                var head = await HeadAsync(catalog, parts);
                var receipt = await RefAsync(catalog, parts, head, "rollbackToTimestamp",
                    new JsonObject { ["timestampMs"] = timestamp, ["branch"] = "main" });
                Result(("previous_snapshot_id", Longs([head["snapshot_id"]?.GetValue<long?>()])),
                    ("current_snapshot_id", Longs([receipt["snapshotId"]?.GetValue<long?>()])));
                return;
            }
            case "cherrypick_snapshot":
            {
                var (catalog, parts) = await TableArgAsync();
                long snapshot = Integer(Arg("snapshot_id", 1), "snapshot_id");
                var head = await HeadAsync(catalog, parts);
                var receipt = await RefAsync(catalog, parts, head, "cherryPick", new JsonObject { ["snapshotId"] = snapshot });
                Result(("source_snapshot_id", Longs([snapshot])), ("current_snapshot_id", Longs([receipt["snapshotId"]?.GetValue<long?>()])));
                return;
            }
            case "fast_forward":
            {
                var (catalog, parts) = await TableArgAsync();
                string from = PythonString(Arg("branch", 1)), to = PythonString(Arg("to", 2));
                var head = await HeadAsync(catalog, parts);
                long? previous = head["refs"]?[from]?["snapshot_id"]?.GetValue<long?>();
                var receipt = await RefAsync(catalog, parts, head, "fastForward", new JsonObject { ["fromBranch"] = from, ["toBranch"] = to });
                Result(("branch_updated", Strings([from])), ("previous_ref", Longs([previous])),
                    ("updated_ref", Longs([receipt["snapshotId"]?.GetValue<long?>()])));
                return;
            }
            case "ancestors_of":
            {
                var (catalog, parts) = await TableArgAsync();
                await AncestorsAsync(catalog, parts, Arg("snapshot_id", 1) is { Kind: not SqlCallValueKind.Null } start
                    ? Integer(start, "snapshot_id") : null);
                return;
            }
            default:
                throw SqlStatementException.Unsupported($"Unsupported Iceberg system procedure {SqlStatementLexer.Repr(procedure)}");
        }
    }

    private async Task CompactAsync(SqlCatalog catalog, string[] parts)
    {
        var head = await HeadAsync(catalog, parts);
        var request = Request("icebergCompact", catalog, parts, catalog.WriteSettings(Namespace(parts)));
        request["options"] = session.Options.DeepClone();
        request["operationId"] = NextOperation();
        request["limits"] = new JsonObject
        {
            ["smallFileBytes"] = 128L << 20, ["maxInputBytes"] = 128L << 20, ["maxRows"] = 1_000_000,
            ["maxDecodedBytes"] = 128L << 20, ["maxOutputBytes"] = 128L << 20, ["maxInputFiles"] = 10_000,
        };
        request["expectedTableUuid"] = head["uuid"]!.DeepClone();
        request["expectedSnapshotId"] = head["snapshot_id"]?.DeepClone();
        request["expectedSchemaId"] = head["schema_id"]!.DeepClone();
        var receipt = await CommitAsync(catalog, request, parts);
        Result(("rewritten_data_files_count", Longs([receipt["inputFiles"]?.GetValue<long>() ?? 0])),
            ("added_data_files_count", Longs([receipt["outputFiles"]?.GetValue<long>() ?? 0])),
            ("rewritten_rows_count", Longs([receipt["rows"]!.GetValue<long>()])));
    }

    /// <summary>Walk parent links from a snapshot through the snapshots metadata table.</summary>
    private async Task AncestorsAsync(SqlCatalog catalog, string[] parts, long? start)
    {
        var request = Request("icebergMetadataTable", catalog, parts);
        request["metadataTable"] = "snapshots";
        request["snapshotId"] = null;
        request["reference"] = null;
        var (schema, batches) = await ArrowAsync(request);
        try
        {
            var byId = new Dictionary<long, (RecordBatch Batch, int Row)>();
            foreach (var batch in batches)
            {
                var ids = (Int64Array)batch.Column(schema.GetFieldIndex("snapshot_id"));
                for (int row = 0; row < batch.Length; row++)
                    if (ids.GetValue(row) is { } id) byId[id] = (batch, row);
            }
            long? cursor = start ?? (await HeadAsync(catalog, parts))["snapshot_id"]?.GetValue<long?>();
            var order = new List<(RecordBatch Batch, int Row, long Id)>();
            var seen = new HashSet<long>();
            while (cursor is { } id && seen.Add(id) && byId.TryGetValue(id, out var location))
            {
                order.Add((location.Batch, location.Row, id));
                var parents = location.Batch.Column(schema.GetFieldIndex("parent_id")) as Int64Array;
                cursor = parents?.GetValue(location.Row);
            }
            // The client copied committed_at values as Python objects, so the column keeps its native type.
            int committedAt = schema.GetFieldIndex("committed_at");
            IArrowArray timestamps;
            if (order.Count == 0 || committedAt < 0) timestamps = new NullArray(order.Count);
            else if (schema.GetFieldByIndex(committedAt).DataType is TimestampType type)
            {
                var builder = new TimestampArray.Builder(type);
                foreach (var (batch, row, _) in order)
                {
                    var values = (TimestampArray)batch.Column(committedAt);
                    if (values.IsNull(row)) builder.AppendNull();
                    else builder.Append(values.GetTimestampUnchecked(row));
                }
                timestamps = builder.Build();
            }
            else timestamps = Longs(order.Select(o => ((Int64Array)o.Batch.Column(committedAt)).GetValue(o.Row)));
            Result(("snapshot_id", Longs(order.Select(o => (long?)o.Id))), ("timestamp", timestamps));
        }
        finally
        {
            foreach (var batch in batches) batch.Dispose();
        }
    }

    /// <summary>Python truthiness of a literal argument.</summary>
    private static bool Truthy(SqlCallValue? value) => value?.Kind switch
    {
        null or SqlCallValueKind.Null => false,
        SqlCallValueKind.Boolean => value.Boolean,
        SqlCallValueKind.Integer => value.Integer != 0,
        SqlCallValueKind.Float => value.Float != 0,
        SqlCallValueKind.String => value.Text!.Length > 0,
        _ => true,
    };

    /// <summary>Python str() of a literal argument.</summary>
    private static string PythonString(SqlCallValue? value) => value?.Kind switch
    {
        null or SqlCallValueKind.Null => "None",
        SqlCallValueKind.String => value.Text!,
        SqlCallValueKind.Boolean => value.Boolean ? "True" : "False",
        SqlCallValueKind.Float => value.Float.ToString("R", CultureInfo.InvariantCulture),
        SqlCallValueKind.Timestamp => $"('timestamp', {value.Integer.ToString(CultureInfo.InvariantCulture)})",
        _ => value.Integer.ToString(CultureInfo.InvariantCulture),
    };

    private static string Describe(SqlCallValue? value) => value?.Kind switch
    {
        SqlCallValueKind.String => SqlStatementLexer.Repr(value.Text!),
        _ => PythonString(value),
    };
}
