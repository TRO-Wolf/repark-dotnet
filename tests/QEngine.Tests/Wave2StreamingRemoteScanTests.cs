using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class Wave2StreamingRemoteScanTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoteS3ScanOver150FilesSucceedsWithMaxStagedFilesOfTwo(bool withDeletionVectors)
    {
        const int fileCount = 150;
        const int rowsPerFile = 2;
        string root = Directory.CreateTempSubdirectory("wave2-scan150-").FullName;
        string warehouseDir = Path.Combine(root, "warehouse");
        string scratchDir = Path.Combine(root, "scratch");
        Directory.CreateDirectory(warehouseDir);
        Directory.CreateDirectory(scratchDir);

        try
        {
            var localCatalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            localCatalog.CreateNamespace("db");
            string schemaJson = """
                {
                  "type":"struct","schema-id":0,
                  "fields":[
                    {"id":1,"name":"id","required":true,"type":"long"},
                    {"id":2,"name":"grp","required":true,"type":"int"}
                  ]
                }
                """;
            var tableId = new[] { "db", "many_files" };
            var created = await localCatalog.WriteAsync(
                new(tableId, IcebergWriteMode.CreateEmpty, Guid.NewGuid(), schemaJson) { FormatVersion = withDeletionVectors ? 3 : 2 },
                static (_, _, _) => new IcebergStagedData([], new string('0', 64)));
            var table = await localCatalog.LoadTableAsync(tableId);

            // Stage 150 distinct Parquet files into one snapshot.
            string stageDir = Path.Combine(root, "stage");
            Directory.CreateDirectory(stageDir);
            var stagedFiles = new List<IcebergDataFile>(fileCount);
            for (int f = 0; f < fileCount; f++)
            {
                string subDir = Path.Combine(stageDir, $"f{f:D4}");
                Directory.CreateDirectory(subDir);
                long baseId = f * rowsPerFile;
                var batch = BuildBatch([baseId, baseId + 1], [f % 5, f % 5]);
                var rel = new Relation(batch.Schema, _ => [batch]);
                var written = IcebergDataWriter.Write(rel, table.Metadata.CurrentSchema, subDir, CancellationToken.None);
                stagedFiles.Add(Assert.Single(written));
            }
            var appReceipt = await localCatalog.WriteAsync(
                new(tableId, IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, ExpectedTableUuid: created.TableUuid),
                (_, targetDir, _) =>
                {
                    var moved = new List<IcebergDataFile>(fileCount);
                    for (int i = 0; i < stagedFiles.Count; i++)
                    {
                        var sf = stagedFiles[i];
                        string src = new Uri(sf.FilePath).LocalPath;
                        string dst = Path.Combine(targetDir, $"part-{i:D4}.parquet");
                        File.Move(src, dst);
                        moved.Add(sf with { FilePath = new Uri(dst).AbsoluteUri });
                    }
                    return new IcebergStagedData(moved, new string('a', 64));
                });

            if (withDeletionVectors)
            {
                table = await localCatalog.LoadTableAsync(tableId);
                var dataFiles = new List<IcebergDataFile>();
                var snap = table.Metadata.SelectSnapshot()!;
                var reader = new IcebergManifestReader();
                await using (var list = await table.Files.OpenReadAsync(snap.ManifestList))
                    await foreach (var m in reader.ReadManifestListAsync(list))
                    {
                        await using var ms = await table.Files.OpenReadAsync(m.ManifestPath);
                        await foreach (var e in reader.ReadManifestAsync(ms, m))
                            if (e.Status != IcebergEntryStatus.Deleted) dataFiles.Add(e.DataFile);
                    }
                Assert.Equal(fileCount, dataFiles.Count);

                await localCatalog.CommitDeletesAsync(
                    new(tableId, Guid.NewGuid(), ExpectedTableUuid: created.TableUuid, ExpectedSnapshotId: appReceipt.SnapshotId),
                    async (tbl, delDir, nextSnapId, ct) =>
                    {
                        var dvInputs = dataFiles.Where((_, idx) => idx % 2 == 0)
                            .Select(df =>
                            {
                                var bm = new Roaring64Bitmap();
                                bm.Add(0);
                                return new IcebergDeletionVectorInput(df.FilePath, bm);
                            }).ToList();
                        string puffinPath = Path.Combine(delDir, "dv-many.puffin");
                        IReadOnlyList<IcebergDataFile> delFiles;
                        await using (var ps = File.Create(puffinPath))
                            delFiles = await IcebergDeletionVector.WritePuffinAsync(ps, new Uri(puffinPath).AbsoluteUri,
                                dvInputs, nextSnapId, tbl.Metadata.LastSequenceNumber + 1, ct);
                        return new IcebergStagedDeletes(delFiles, new string('d', 64));
                    });
            }

            table = await localCatalog.LoadTableAsync(tableId);
            string localTableRoot = new Uri(table.Metadata.Location).LocalPath.TrimEnd(Path.DirectorySeparatorChar);
            string s3TablePrefix = "s3://scan-bucket/db/many_files";

            int puffinFullGets = 0;
            int puffinRangeGets = 0;
            var handler = new LocalTreeS3Handler(localTableRoot, "scan-bucket/db/many_files", (relPath, isRange) =>
            {
                if (relPath.EndsWith(".puffin", StringComparison.Ordinal))
                {
                    if (isRange) Interlocked.Increment(ref puffinRangeGets);
                    else Interlocked.Increment(ref puffinFullGets);
                }
            });

            using var http = new HttpClient(handler);
            // Enforce MaxStagedFiles = 2 — old scan staged all 150 files at once and exploded at file #3!
            using var s3 = new IcebergS3FileIO(http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("scan-bucket", "db/many_files/")], new FixedCreds(), new(scratchDir)
                {
                    Clock = new FixedClock(),
                    MaxRetries = 0,
                    MaxStagedFiles = 2,
                    MaxScratchBytes = 64L << 20
                });
            var mapped = new IcebergMappedFileIO(s3, table.Metadata.Location.TrimEnd('/') + "/", s3TablePrefix + "/");
            var remoteTable = await IcebergTable.LoadAsync(mapped, table.MetadataLocation);

            var scan = QueryEngine.BindIceberg(remoteTable, new(BatchSize: 64));
            var ids = new List<long>();
            foreach (var batch in scan.Read(CancellationToken.None))
            {
                using (batch)
                {
                    var idCol = (Int64Array)batch.Column("id");
                    for (int i = 0; i < batch.Length; i++) ids.Add(idCol.GetValue(i)!.Value);
                }
            }

            int expectedCount = withDeletionVectors
                ? (fileCount * rowsPerFile) - (fileCount / 2)
                : fileCount * rowsPerFile;
            Assert.Equal(expectedCount, ids.Count);
            Assert.Equal(expectedCount, ids.Distinct().Count());
            Assert.Equal(0, s3.ReservedScratchBytes);
            Assert.Empty(Directory.EnumerateFiles(scratchDir));
            if (withDeletionVectors)
            {
                // All 75 DVs reside in one Puffin file and are coalesced into a single bounded range GET.
                Assert.InRange(puffinRangeGets, 1, fileCount / 2);
                Assert.Equal(1, puffinRangeGets);
                Assert.Equal(0, puffinFullGets);
            }
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    private static RecordBatch BuildBatch(long[] ids, int[] grps)
    {
        var idBuilder = new Int64Array.Builder();
        foreach (long v in ids) idBuilder.Append(v);
        var grpBuilder = new Int32Array.Builder();
        foreach (int v in grps) grpBuilder.Append(v);
        var schema = new Schema(
        [
            new Field("id", Int64Type.Default, nullable: false),
            new Field("grp", Int32Type.Default, nullable: false)
        ], null);
        return new RecordBatch(schema, [idBuilder.Build(), grpBuilder.Build()], ids.Length);
    }

    private sealed class LocalTreeS3Handler(string rootDir, string prefix, Action<string, bool> onGet) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            string key = Uri.UnescapeDataString(request.RequestUri!.AbsolutePath.TrimStart('/'));
            string rel = key.StartsWith(prefix + "/", StringComparison.Ordinal) ? key[(prefix.Length + 1)..] : key;
            string fullPath = Path.Combine(rootDir, rel.Replace('/', Path.DirectorySeparatorChar));
            if (!File.Exists(fullPath)) return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request });
            byte[] data = File.ReadAllBytes(fullPath);
            string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(data))[..16]}\"";
            if (request.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = request, Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = data.Length;
                h.Headers.ETag = new EntityTagHeaderValue(etag);
                return Task.FromResult(h);
            }
            bool isRange = request.Headers.Range is not null;
            onGet(rel, isRange);
            if (isRange)
            {
                var range = request.Headers.Range!.Ranges.Single();
                int from = (int)range.From!.Value, to = Math.Min(data.Length - 1, (int)range.To!.Value);
                byte[] slice = data[from..(to + 1)];
                var r = new HttpResponseMessage(HttpStatusCode.PartialContent) { RequestMessage = request, Content = new ByteArrayContent(slice) };
                r.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, data.Length);
                r.Content.Headers.ContentLength = slice.Length;
                r.Headers.ETag = new EntityTagHeaderValue(etag);
                return Task.FromResult(r);
            }
            var full = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = request, Content = new ByteArrayContent(data) };
            full.Content.Headers.ContentLength = data.Length;
            full.Headers.ETag = new EntityTagHeaderValue(etag);
            return Task.FromResult(full);
        }
    }

    private sealed class FixedClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
    }

    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAWAVE2", "wave2-secret", "wave2-tok", new(2026, 6, 1, 13, 0, 0, TimeSpan.Zero)));
    }
}
