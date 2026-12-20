using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Rest;

/// <summary>Synthetic REST and versioned S3 protocol surface; never contacts a provider.</summary>
internal sealed class RestPublicationFixture : IAsyncDisposable
{
    internal const string InputDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private const string Location = "s3://fixture-bucket/warehouse/lab/orders";
    private const string Warehouse = "s3://fixture-bucket/warehouse";
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("rest-writer-test-");
    private readonly HttpListener listener = new();
    private readonly Task serving;
    private readonly Dictionary<string, string?> previous;
    private readonly Dictionary<string, byte[]> objects = new(StringComparer.Ordinal);
    private readonly Dictionary<string, byte[]> uploadedObjects = new(StringComparer.Ordinal);
    private readonly object gate = new();
    private readonly JsonObject metadata;
    private readonly string uuid = Guid.NewGuid().ToString("D");
    private string metadataLocation = "";
    private readonly string uri;
    private bool inlineMismatch, objectIdentityFailure;
    internal string Attempts { get; }
    internal int Posts { get; private set; }
    internal int Uploads { get; private set; }
    internal int Loads { get; private set; }
    internal int Deletes { get; private set; }
    internal bool LoseAcknowledgement { get; set; }
    internal bool RejectNextManifestUpload { get; set; }
    internal bool ConcurrentRequests { get; set; }
    internal Action<string, byte[]>? BeforeUpload { get; set; }
    internal Action? BeforeCommit { get; set; }
    internal Func<Task>? BeforeCommitAsync { get; set; }
    internal JsonObject? LastCommit { get; private set; }
    internal long CurrentSnapshot => metadata["current-snapshot-id"]!.GetValue<long>();
    internal int SnapshotCount => metadata["snapshots"]!.AsArray().Count;
    internal IReadOnlyDictionary<string, byte[]> UploadedObjects
    {
        get { lock (gate) return uploadedObjects.ToDictionary(pair => pair.Key, pair => pair.Value.ToArray()); }
    }

    internal RestPublicationFixture()
    {
        using var port = new TcpListener(IPAddress.Loopback, 0);
        port.Start();
        int number = ((IPEndPoint)port.LocalEndpoint).Port;
        port.Stop();
        uri = $"http://127.0.0.1:{number}/";
        Attempts = root.CreateSubdirectory("attempts").FullName;
        string scratch = root.CreateSubdirectory("scratch").FullName;
        string journal = root.CreateSubdirectory("journal").FullName;
        Dictionary<string, string?> policy = new()
        {
            ["QENGINE_ICEBERG_REST_ORIGIN"] = uri,
            ["QENGINE_ICEBERG_REST_TOKEN"] = null,
            ["QENGINE_ICEBERG_S3_ORIGIN"] = uri,
            ["QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS"] = "[\"s3://fixture-bucket/warehouse/\"]",
            ["QENGINE_ICEBERG_SCRATCH_ROOT"] = scratch,
            ["QENGINE_ICEBERG_SCRATCH_MAX_BYTES"] = null,
            ["QENGINE_ICEBERG_REST_JOURNAL"] = journal,
            ["QENGINE_ICEBERG_REST_WRITE_TABLE"] = JsonSerializer.Serialize(new
                { Uri = uri, Warehouse, Identifier = new[] { "lab", "orders" }, TableUuid = uuid, Location }, JsonSerializerOptions.Web),
            ["AWS_ACCESS_KEY_ID"] = "SYNTHETICACCESSKEY1234",
            ["AWS_SECRET_ACCESS_KEY"] = "syntheticSecretForOfflineProtocolTests1234",
            ["AWS_SESSION_TOKEN"] = null,
            ["AWS_CREDENTIAL_EXPIRATION"] = null,
            ["TMPDIR"] = Attempts
        };
        previous = policy.Keys.ToDictionary(key => key, Environment.GetEnvironmentVariable);
        foreach (var (key, value) in policy) Environment.SetEnvironmentVariable(key, value);
        metadata = JsonNode.Parse("""
            {"format-version":2,"table-uuid":"","location":"","last-sequence-number":0,
            "last-updated-ms":1700000000000,"last-column-id":1,"current-schema-id":0,
            "schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],
            "partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
            "sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"properties":{},
            "snapshots":[],"snapshot-log":[],"refs":{}}
            """)!.AsObject();
        metadata["table-uuid"] = uuid;
        metadata["location"] = Location;
        PublishMetadata();
        listener.Prefixes.Add(uri);
        listener.Start();
        serving = ServeAsync();
    }

    internal IcebergRemoteReadSettings Settings => new()
    {
        Uri = uri, Warehouse = Warehouse, Storage = new IcebergRemoteS3Storage
        {
            Endpoint = uri, Region = "us-east-1", AllowedLocations = ["s3://fixture-bucket/warehouse/"],
            ScratchDirectory = Path.Combine(root.FullName, "scratch")
        }
    };

    internal Task<IcebergRestWriter> OpenAsync() => IcebergRestWriter.OpenAsync(Settings, ["lab", "orders"], ["lab"], default);

    internal IcebergWriteRequest Request() => new(["lab", "orders"], IcebergWriteMode.Append, Guid.NewGuid(),
        metadata["schemas"]![0]!.ToJsonString(), uuid, RequireExpectedSnapshot: true);

    internal string Digest(IcebergSchema schema, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        Assert.Empty(Directory.EnumerateFileSystemEntries(Attempts));
        return InputDigest;
    }

    internal IcebergWriteReceipt SeedLegacyIntent(IcebergWriteRequest request, bool otherTarget = false)
    {
        // Independent 0.66 request and intent shapes. No new completion marker or journal migration.
        string target = Hash(new { Uri = uri, Warehouse, Identifier = new[] { "lab", "orders" }, TableUuid = uuid, Location });
        string fingerprint = Hash(new { target, request.Mode, request.RequireExpectedSnapshot,
            request.ExpectedSnapshotId, request.InputSchemaJson, InputSha256 = InputDigest });
        if (request.ExpectedSchemaId.HasValue || request.ExpectedSpecId.HasValue)
            fingerprint = Hash(new { fingerprint, request.ExpectedSchemaId, request.ExpectedSpecId });
        string manifest = Location + "/metadata/legacy-manifest-list.avro";
        var receipt = new IcebergWriteReceipt(uuid, 100, request.OperationId, 3, false);
        new IcebergRestJournal().Claim(new(otherTarget ? "different-target" : target, fingerprint, manifest, receipt));
        Mutate(value => AddSnapshot(value, 100, value["current-snapshot-id"]?.GetValue<long>(), new JsonObject
        {
            ["operation"] = "append", ["qengine.commit-id"] = request.OperationId.ToString("D"),
            ["qengine.input-sha256"] = fingerprint
        }, manifest));
        return receipt;
    }

    internal void Successor(long id) => Mutate(value => AddSnapshot(value, id, value["current-snapshot-id"]?.GetValue<long>(),
        new JsonObject { ["operation"] = "append" }, Location + $"/metadata/successor-{id}.avro"));

    internal void Expire(long id) => Mutate(value => RemoveSnapshot(value, id));

    internal void Rollback(long id) => Mutate(value =>
    {
        long timestamp = value["last-updated-ms"]!.GetValue<long>() + 1;
        value["current-snapshot-id"] = id;
        value["refs"]!["main"]!["snapshot-id"] = id;
        value["last-updated-ms"] = timestamp;
        value["snapshot-log"]!.AsArray().Add(new JsonObject { ["snapshot-id"] = id, ["timestamp-ms"] = timestamp });
    });

    private static void RemoveSnapshot(JsonObject value, long id)
    {
        foreach (string name in new[] { "snapshots", "snapshot-log" })
        {
            var rows = value[name]!.AsArray();
            foreach (var row in rows.Where(row => row!["snapshot-id"]!.GetValue<long>() == id).ToArray())
                rows.Remove(row);
        }
    }

    private static void AddSnapshot(JsonObject value, long id, long? parent, JsonObject summary, string manifest)
    {
        long sequence = value["last-sequence-number"]!.GetValue<long>() + 1;
        long timestamp = value["last-updated-ms"]!.GetValue<long>() + 1;
        var snapshot = new JsonObject
        {
            ["snapshot-id"] = id, ["sequence-number"] = sequence, ["timestamp-ms"] = timestamp,
            ["manifest-list"] = manifest, ["schema-id"] = 0, ["summary"] = summary
        };
        if (parent is not null) snapshot["parent-snapshot-id"] = parent;
        value["snapshots"]!.AsArray().Add(snapshot);
        value["snapshot-log"]!.AsArray().Add(new JsonObject { ["snapshot-id"] = id, ["timestamp-ms"] = timestamp });
        value["current-snapshot-id"] = id;
        value["last-sequence-number"] = sequence;
        value["last-updated-ms"] = timestamp;
        value["refs"]!["main"] = new JsonObject { ["snapshot-id"] = id, ["type"] = "branch" };
    }

    internal void DamageProof(string change) => Mutate(value =>
    {
        switch (change)
        {
            case "expired": RemoveSnapshot(value, value["snapshots"]![0]!["snapshot-id"]!.GetValue<long>()); break;
            case "gap": RemoveSnapshot(value, value["snapshots"]![1]!["snapshot-id"]!.GetValue<long>()); break;
            case "unrelated": value["snapshots"]!.AsArray()[^1]!.AsObject().Remove("parent-snapshot-id"); break;
            case "manifest": value["snapshots"]![0]!["manifest-list"] = Location + "/metadata/wrong.avro"; break;
            case "operation": value["snapshots"]![0]!["summary"]!["qengine.commit-id"] = Guid.NewGuid().ToString("D"); break;
            case "fingerprint": value["snapshots"]![0]!["summary"]!["qengine.input-sha256"] = new string('d', 64); break;
            case "uuid": value["table-uuid"] = Guid.NewGuid().ToString("D"); break;
            case "location": value["location"] = Location + "-replaced"; break;
            case "inline-mismatch": inlineMismatch = true; break;
            case "object-identity": objectIdentityFailure = true; break;
            default: throw new ArgumentException("Unknown proof mutation.");
        }
    });

    internal void Mutate(Action<JsonObject> update)
    {
        lock (gate) { update(metadata); PublishMetadata(); }
    }

    // Model externally authored inventory that the native writer would never produce.
    internal async Task ReplaceSeedInventoryAsync(IcebergManifestContent content, params IcebergDataFile[] data)
    {
        var table = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(metadata.ToJsonString()));
        var snapshot = Assert.Single(table.Snapshots);
        var writer = new IcebergManifestWriter();
        using var manifest = new MemoryStream();
        string path = Location + "/metadata/external.avro";
        var descriptor = await writer.WriteManifestAsync(manifest, path, table.CurrentSchema,
            table.PartitionSpecs.Single(), content, snapshot.SnapshotId, snapshot.SequenceNumber,
            data.Select(file => new IcebergManifestWriteEntry(IcebergEntryStatus.Added, null, null, null, file)));
        using var list = new MemoryStream();
        await writer.WriteManifestListAsync(list, snapshot.SnapshotId, null, snapshot.SequenceNumber, new[] { descriptor });
        string listPath = Location + "/metadata/external-list.avro";
        Mutate(value =>
        {
            objects.Add(new Uri(path).AbsolutePath, manifest.ToArray());
            objects.Add(new Uri(listPath).AbsolutePath, list.ToArray());
            value["snapshots"]![0]!["manifest-list"] = listPath;
        });
    }

    internal async Task<IcebergManifestEntry[]> EntriesAsync(long snapshotId)
    {
        byte[] list;
        lock (gate)
        {
            string path = metadata["snapshots"]!.AsArray().Single(value => value!["snapshot-id"]!.GetValue<long>() == snapshotId)!
                ["manifest-list"]!.GetValue<string>();
            list = objects[new Uri(path).AbsolutePath];
        }
        var reader = new IcebergManifestReader();
        var entries = new List<IcebergManifestEntry>();
        await using var input = new MemoryStream(list);
        await foreach (var manifest in reader.ReadManifestListAsync(input))
        {
            byte[] bytes;
            lock (gate) bytes = objects[new Uri(manifest.ManifestPath).AbsolutePath];
            await using var stream = new MemoryStream(bytes);
            await foreach (var entry in reader.ReadLiveEntriesAsync(stream, manifest)) entries.Add(entry);
        }
        return entries.ToArray();
    }

    internal string JournalPath => Path.Combine(root.FullName, "journal", "iceberg-publications.db");

    internal void CorruptJournal() => ExecuteJournalSql("UPDATE publication SET intent='corrupt'");

    internal void ExecuteJournalSql(string statement)
    {
        using var db = new SqliteConnection($"Data Source={JournalPath};Pooling=False");
        db.Open();
        using var command = db.CreateCommand();
        command.CommandText = statement;
        command.ExecuteNonQuery();
    }

    private void PublishMetadata()
    {
        metadataLocation = Location + "/metadata/" + Guid.NewGuid().ToString("N") + ".json";
        objects[new Uri(metadataLocation).AbsolutePath] = Encoding.UTF8.GetBytes(metadata.ToJsonString());
    }

    private async Task ServeAsync()
    {
        var active = new List<Task>();
        while (listener.IsListening)
        {
            HttpListenerContext context;
            try { context = await listener.GetContextAsync(); }
            catch (Exception error) when (error is HttpListenerException or ObjectDisposedException) { break; }
            if (ConcurrentRequests)
            {
                active.Add(Task.Run(async () =>
                {
                    try { await HandleAsync(context); }
                    finally { context.Response.Close(); }
                }));
            }
            else
            {
                try { await HandleAsync(context); }
                finally { context.Response.Close(); }
            }
        }
        if (active.Count > 0) await Task.WhenAll(active);
    }

    private async Task HandleAsync(HttpListenerContext context)
    {
        var request = context.Request;
        var response = context.Response;
        string path = request.Url!.AbsolutePath;
        if (path == "/v1/config")
        {
            await ReplyAsync(response, Encoding.UTF8.GetBytes("""
                {"defaults":{},"overrides":{},"endpoints":["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}
                """));
            return;
        }
        if (path == "/v1/namespaces/lab/tables/orders")
        {
            if (request.HttpMethod == "POST")
            {
                lock (gate) Posts++;
                var input = (await JsonNode.ParseAsync(request.InputStream))!.AsObject();
                lock (gate) LastCommit = (JsonObject)input.DeepClone();
                BeforeCommit?.Invoke();
                if (BeforeCommitAsync is not null) await BeforeCommitAsync();
                bool conflict;
                lock (gate)
                    conflict = input["requirements"]!.AsArray().Any(requirement => requirement!["type"]!.GetValue<string>() switch
                    {
                        "assert-table-uuid" => requirement["uuid"]!.GetValue<string>() != metadata["table-uuid"]!.GetValue<string>(),
                        "assert-ref-snapshot-id" => requirement["snapshot-id"]?.GetValue<long>() != metadata["current-snapshot-id"]?.GetValue<long>(),
                        "assert-current-schema-id" => requirement["current-schema-id"]!.GetValue<int>() != metadata["current-schema-id"]!.GetValue<int>(),
                        "assert-default-spec-id" => requirement["default-spec-id"]!.GetValue<int>() != metadata["default-spec-id"]!.GetValue<int>(),
                        "assert-default-sort-order-id" => requirement["default-sort-order-id"]!.GetValue<int>() != metadata["default-sort-order-id"]!.GetValue<int>(),
                        _ => true
                    });
                if (conflict)
                {
                    response.StatusCode = 409;
                    await ReplyAsync(response, "{}"u8.ToArray());
                    return;
                }
                var snapshot = input["updates"]![0]!["snapshot"]!.DeepClone();
                lock (gate)
                {
                    metadata["snapshots"]!.AsArray().Add(snapshot);
                    long id = snapshot["snapshot-id"]!.GetValue<long>();
                    metadata["current-snapshot-id"] = id;
                    metadata["last-sequence-number"] = snapshot["sequence-number"]!.DeepClone();
                    metadata["last-updated-ms"] = snapshot["timestamp-ms"]!.DeepClone();
                    metadata["refs"]!["main"] = new JsonObject { ["snapshot-id"] = id, ["type"] = "branch" };
                    metadata["snapshot-log"]!.AsArray().Add(new JsonObject
                        { ["snapshot-id"] = id, ["timestamp-ms"] = snapshot["timestamp-ms"]!.DeepClone() });
                    PublishMetadata();
                }
                if (LoseAcknowledgement)
                {
                    response.ContentLength64 = 10;
                    await response.OutputStream.WriteAsync("{"u8.ToArray());
                    response.Abort();
                    return;
                }
            }
            else Loads++;
            byte[] bytes;
            lock (gate)
            {
                var inline = metadata.DeepClone();
                if (inlineMismatch) inline["last-updated-ms"] = metadata["last-updated-ms"]!.GetValue<long>() + 1;
                bytes = Encoding.UTF8.GetBytes(new JsonObject
                    { ["metadata-location"] = metadataLocation, ["metadata"] = inline }.ToJsonString());
            }
            await ReplyAsync(response, bytes);
            return;
        }
        if (request.HttpMethod == "DELETE")
        {
            lock (gate) Deletes++;
            response.StatusCode = 405;
            response.ContentLength64 = 0;
            return;
        }
        if (request.HttpMethod == "PUT")
        {
            lock (gate) Uploads++;
            Assert.Equal("*", request.Headers["If-None-Match"]);
            using var output = new MemoryStream();
            await request.InputStream.CopyToAsync(output);
            string destination = "s3://fixture-bucket" + path["/fixture-bucket".Length..];
            byte[] bytes = output.ToArray();
            BeforeUpload?.Invoke(destination, bytes);
            if (RejectNextManifestUpload && destination.EndsWith(".avro", StringComparison.Ordinal))
            {
                RejectNextManifestUpload = false;
                response.StatusCode = 403;
                response.ContentLength64 = 0;
                return;
            }
            lock (gate)
            {
                objects[path["/fixture-bucket".Length..]] = bytes;
                uploadedObjects[destination] = bytes;
            }
            response.Headers["ETag"] = "\"synthetic-object\"";
            response.ContentLength64 = 0;
            return;
        }
        byte[] body;
        lock (gate) body = objects[path["/fixture-bucket".Length..]];
        response.Headers["ETag"] = "\"synthetic-object\"";
        response.Headers["x-amz-version-id"] = "synthetic-version";
        if (request.HttpMethod == "HEAD") { response.ContentLength64 = body.Length; return; }
        if (objectIdentityFailure) { response.StatusCode = 412; response.ContentLength64 = 0; return; }
        Assert.Equal("\"synthetic-object\"", request.Headers["If-Match"]);
        string[] interval = request.Headers["Range"]!["bytes=".Length..].Split('-');
        int from = int.Parse(interval[0], System.Globalization.CultureInfo.InvariantCulture);
        int to = int.Parse(interval[1], System.Globalization.CultureInfo.InvariantCulture);
        response.StatusCode = 206;
        response.Headers["Content-Range"] = $"bytes {from}-{to}/{body.Length}";
        await ReplyAsync(response, body[from..(to + 1)]);
    }

    private static async Task ReplyAsync(HttpListenerResponse response, byte[] bytes)
    {
        response.ContentType = "application/json";
        response.ContentLength64 = bytes.Length;
        await response.OutputStream.WriteAsync(bytes);
    }

    private static string Hash<T>(T value) => Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(value)));

    public async ValueTask DisposeAsync()
    {
        listener.Stop();
        listener.Close();
        try { await serving; }
        finally
        {
            foreach (var (key, value) in previous) Environment.SetEnvironmentVariable(key, value);
            root.Delete(recursive: true);
        }
    }
}
