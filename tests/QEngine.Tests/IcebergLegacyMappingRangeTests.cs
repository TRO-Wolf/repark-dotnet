using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergLegacyMappingRangeTests
{
    [Fact]
    public async Task SparseMappedReadsKeepHistoricalIdsWhenCurrentNamesAreReused()
    {
        using var fixture = new Fixture();
        var table = await fixture.Load();
        var options = new EngineOptions(BatchSize: 17) { ParquetParallelism = 2 };
        var current = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options, ["id", "note", "label"]);
        var historical = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table, snapshotId: 1001), options, ["id", "label"]);
        for (int action = 0; action < 2; action++)
        {
            QueryMetrics? metrics = null;
            var ids = new List<long?>();
            foreach (var batch in QueryResources.Execute(current, options, default, done => metrics = done))
            {
                using (batch)
                    for (int row = 0; row < batch.Length; row++)
                    {
                        long id = ((Int64Array)batch.Column(0)).GetValue(row)!.Value;
                        ids.Add(id);
                        Assert.Equal($"original-{id}", ((StringArray)batch.Column(1)).GetString(row));
                        Assert.Equal(id < Fixture.Rows ? null : $"replacement-{id}", ((StringArray)batch.Column(2)).GetString(row));
                    }
            }
            Assert.Equal(Enumerable.Range(0, Fixture.Rows * 2).Select(id => (long?)id), ids.Order());
            Assert.Equal(20, metrics!.ParquetColumnChunksRead);
            if (!OperatingSystem.IsWindows()) Assert.True(metrics.S3FetchedBytes < metrics.S3ObjectBytes / 2);
            Assert.Equal(0, fixture.Files.ReservedScratchBytes);
            Assert.True(fixture.ScratchEmpty);
        }
        var previous = new List<long?>();
        foreach (var batch in QueryResources.Execute(historical, options, default, null))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                {
                    long id = ((Int64Array)batch.Column(0)).GetValue(row)!.Value;
                    previous.Add(id);
                    Assert.Equal($"original-{id}", ((StringArray)batch.Column(1)).GetString(row));
                }
        Assert.Equal(Enumerable.Range(0, Fixture.Rows).Select(id => (long?)id), previous.Order());
        Assert.All(fixture.Requests.Where(request => request.Method == HttpMethod.Get), request =>
        {
            Assert.Equal("\"immutable-fixture\"", request.Tag);
            Assert.Equal("?versionId=fixture-version", request.Query);
        });
        Assert.True(fixture.ScratchEmpty);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnknownLegacyNamesInUnselectedSubtreesFailBeforeSparsePagesAreFetched(bool child)
    {
        using var fixture = new Fixture(child ? "unknown-child" : "unknown-root");
        var table = await fixture.Load();
        var options = new EngineOptions();
        var relation = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options, ["id"]);
        Assert.Throws<InvalidDataException>(() => QueryResources.Execute(relation, options, default, null).ToArray());
        if (!OperatingSystem.IsWindows())
        {
            var request = Assert.Single(fixture.Requests, request => request.Method == HttpMethod.Get && request.Key == "data/legacy.parquet");
            Assert.Equal(fixture.Objects[request.Key].Length - 64 * 1024, request.Start);
        }
        Assert.Equal(0, fixture.Files.ReservedScratchBytes);
        Assert.True(fixture.ScratchEmpty);
    }

    private sealed record Request(HttpMethod Method, string Key, string Query, long? Start, string? Tag);

    // Every request is handled in memory. No socket, live service or external credential is used.
    private sealed class Fixture : IDisposable
    {
        internal const int Rows = 128;
        private const string Prefix = "s3://mapping-fixture/table/";
        private readonly string root = Directory.CreateTempSubdirectory("qengine-legacy-ranges-").FullName;
        private readonly HttpClient http;
        internal Dictionary<string, byte[]> Objects { get; } = new(StringComparer.Ordinal);
        internal ConcurrentQueue<Request> Requests { get; } = new();
        internal IcebergS3FileIO Files { get; }
        internal bool ScratchEmpty => !Directory.Exists(Path.Combine(root, "scratch")) || !Directory.EnumerateFiles(Path.Combine(root, "scratch")).Any();

        internal Fixture(string? fault = null)
        {
            Objects["data/legacy.parquet"] = Write(legacy: true, fault);
            Objects["data/identified.parquet"] = Write(legacy: false, null);
            http = new(new Handler(this));
            Files = new(http, new Uri("https://objects.example/"), "us-east-1", [new("mapping-fixture", "table/")],
                new Credentials(), new(Path.Combine(root, "scratch")) { MaxRangeBytes = 1 << 20, MaxScratchBytes = 4 << 20, MaxRetries = 0 });
        }

        internal async Task<IcebergTable> Load()
        {
            string json = """
                {"format-version":2,"table-uuid":"96bc5154-7f68-4a85-9ad8-b8a400b7f6fe","location":"$prefix",
                "last-sequence-number":2,"last-updated-ms":2000,"last-column-id":12,
                "schemas":[{"type":"struct","schema-id":0,"fields":[
                  {"id":1,"name":"id","required":true,"type":"long"},
                  {"id":2,"name":"label","required":false,"type":"string"},
                  {"id":10,"name":"payload","required":false,"type":{"type":"struct","fields":[
                    {"id":11,"name":"tag","required":false,"type":"string"},{"id":12,"name":"wide","required":false,"type":"string"}]}}]},
                  {"type":"struct","schema-id":1,"fields":[
                  {"id":1,"name":"id","required":true,"type":"long"},
                  {"id":2,"name":"note","required":false,"type":"string"},
                  {"id":3,"name":"label","required":false,"type":"string"},
                  {"id":10,"name":"details","required":false,"type":{"type":"struct","fields":[
                    {"id":11,"name":"note","required":false,"type":"string"},{"id":12,"name":"wide","required":false,"type":"string"}]}}]}],
                "current-schema-id":1,"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
                "sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"properties":{},
                "current-snapshot-id":1002,"snapshots":[
                  {"snapshot-id":1001,"sequence-number":1,"timestamp-ms":1000,"schema-id":0,"manifest-list":"$prefixmetadata/first-list.avro","summary":{"operation":"append"}},
                  {"snapshot-id":1002,"parent-snapshot-id":1001,"sequence-number":2,"timestamp-ms":2000,"schema-id":1,"manifest-list":"$prefixmetadata/current-list.avro","summary":{"operation":"append"}}],
                "snapshot-log":[{"timestamp-ms":1000,"snapshot-id":1001},{"timestamp-ms":2000,"snapshot-id":1002}]}
                """.Replace("$prefix", Prefix, StringComparison.Ordinal);
            var node = System.Text.Json.Nodes.JsonNode.Parse(json)!.AsObject();
            node["properties"]!["schema.name-mapping.default"] = """
                [{"field-id":1,"names":["id"]},{"field-id":2,"names":["label","note","previous_label"]},
                 {"field-id":3,"names":["replacement"]},{"field-id":10,"names":["payload","details"],"fields":[
                 {"field-id":11,"names":["tag","note"]},{"field-id":12,"names":["wide"]}]}]
                """;
            var metadata = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(node.ToJsonString()));
            var writer = new IcebergManifestWriter(new() { Codec = "null" });
            var first = await Manifest("legacy", 1001, 1, metadata.Schemas[0]);
            var second = await Manifest("identified", 1002, 2, metadata.CurrentSchema);
            await List("first-list", 1001, null, 1, [first]);
            await List("current-list", 1002, 1001, 2, [first, second]);
            Objects["metadata/current.json"] = Encoding.UTF8.GetBytes(node.ToJsonString());
            return await IcebergTable.LoadAsync(Files, Prefix + "metadata/current.json");

            async Task<IcebergManifest> Manifest(string name, long snapshot, long sequence, IcebergSchema schema)
            {
                using var output = new MemoryStream();
                var file = new IcebergDataFile { Content = IcebergFileContent.Data, FilePath = Prefix + "data/" + name + ".parquet",
                    FileFormat = "PARQUET", RecordCount = Rows, FileSizeInBytes = Objects["data/" + name + ".parquet"].Length,
                    Partition = new Dictionary<int, object?>() };
                var manifest = await writer.WriteManifestAsync(output, Prefix + "metadata/" + name + ".avro", schema,
                    metadata.PartitionSpecs[0], IcebergManifestContent.Data, snapshot, sequence,
                    [new IcebergManifestWriteEntry(IcebergEntryStatus.Added, snapshot, sequence, sequence, file)]);
                Objects["metadata/" + name + ".avro"] = output.ToArray();
                return manifest;
            }
            async Task List(string name, long snapshot, long? parent, long sequence, IcebergManifest[] manifests)
            {
                using var output = new MemoryStream();
                await writer.WriteManifestListAsync(output, snapshot, parent, sequence, manifests);
                Objects["metadata/" + name + ".avro"] = output.ToArray();
            }
        }

        private byte[] Write(bool legacy, string? fault)
        {
            Field Field(string name, IArrowType type, int id) => new(name, type, id != 1,
                legacy ? null : new Dictionary<string, string> { ["PARQUET:field_id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) });
            var nested = new StructType([Field(fault == "unknown-child" ? "unmapped" : "tag", StringType.Default, 11), Field("wide", StringType.Default, 12)]);
            var fields = new List<Field> { Field("id", Int64Type.Default, 1), Field(legacy ? "label" : "note", StringType.Default, 2) };
            if (!legacy) fields.Add(Field("label", StringType.Default, 3));
            fields.Add(Field(fault == "unknown-root" ? "unmapped" : "payload", nested, 10));
            var schema = new Schema(fields, null);
            int start = legacy ? 0 : Rows;
            var values = new List<IArrowArray> { new Int64Array.Builder().AppendRange(Enumerable.Range(start, Rows).Select(id => (long)id)).Build(),
                Strings(id => $"original-{id}") };
            if (!legacy) values.Add(Strings(id => $"replacement-{id}"));
            values.Add(new StructArray(nested, Rows, [Strings(id => $"tag-{id}"), Strings(id => string.Concat(Enumerable.Range(0, 32)
                .Select(part => Convert.ToHexString(SHA512.HashData(Encoding.UTF8.GetBytes($"{id}/{part}"))))))], ArrowBuffer.Empty));
            string path = Path.Combine(root, legacy ? "legacy.parquet" : "identified.parquet");
            using (var writer = new FileWriter(path, schema))
            using (var batch = new RecordBatch(schema, values, Rows)) writer.WriteRecordBatch(batch, 32);
            return File.ReadAllBytes(path);

            StringArray Strings(Func<int, string> text) => new StringArray.Builder().AppendRange(Enumerable.Range(start, Rows).Select(text)).Build();
        }

        public void Dispose() { Files.Dispose(); http.Dispose(); Directory.Delete(root, true); }

        private sealed class Credentials : IIcebergS3CredentialProvider
        {
            public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default) =>
                ValueTask.FromResult(new IcebergS3Credentials("MAPPINGFIXTURE", "synthetic-fixture-secret"));
        }

        private sealed class Handler(Fixture fixture) : HttpMessageHandler
        {
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage message, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var uri = message.RequestUri!;
                Assert.Equal("objects.example", uri.Host);
                Assert.StartsWith("/mapping-fixture/table/", uri.AbsolutePath);
                string key = uri.AbsolutePath["/mapping-fixture/table/".Length..];
                byte[] data = fixture.Objects[key];
                var range = message.Headers.Range?.Ranges.Single();
                string? tag = message.Headers.IfMatch.SingleOrDefault()?.ToString();
                fixture.Requests.Enqueue(new(message.Method, key, uri.Query, range?.From, tag));
                bool head = message.Method == HttpMethod.Head;
                long start = range?.From ?? 0, end = range?.To ?? data.Length - 1;
                if (!head)
                {
                    Assert.Equal("\"immutable-fixture\"", tag);
                    Assert.Equal("?versionId=fixture-version", uri.Query);
                }
                var response = new HttpResponseMessage(head ? HttpStatusCode.OK : HttpStatusCode.PartialContent)
                { RequestMessage = message, Content = new ByteArrayContent(head ? [] : data[(int)start..((int)end + 1)]) };
                response.Headers.ETag = new("\"immutable-fixture\"");
                response.Headers.Add("x-amz-version-id", "fixture-version");
                response.Content.Headers.ContentLength = head ? data.Length : end - start + 1;
                if (!head) response.Content.Headers.ContentRange = new ContentRangeHeaderValue(start, end, data.Length);
                return Task.FromResult(response);
            }
        }
    }
}
