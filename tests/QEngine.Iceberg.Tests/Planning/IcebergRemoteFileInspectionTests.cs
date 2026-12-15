using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class IcebergRemoteFileInspectionTests
{
    private const string OriginalPrefix = "iceberg-fixture://v2-deletes/";
    private const string StoragePrefix = "s3://inventory-bucket/granted/table/";
    private const string Tag = "\"inventory-object\"";
    private const string Version = "immutable-version";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RetentionRejectsRemoteStorageBeforeOpeningManifestLists(bool relocated)
    {
        using var inventory = new Inventory(relocated);
        await inventory.WriteList([]);
        var table = await inventory.Load();
        int requests = inventory.Requests.Count;
        await Assert.ThrowsAsync<NotSupportedException>(() => IcebergRetentionInspection.InspectAsync(table));
        Assert.Equal(requests, inventory.Requests.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task S3InventoryPreservesLiveDataAndDeletesWithoutParquetReadsOrScratch(bool relocated)
    {
        using var inventory = new Inventory(relocated);
        var data = await inventory.WriteManifest("data", [inventory.Entry("gone.parquet", status: IcebergEntryStatus.Deleted),
            inventory.Entry("live.parquet")]);
        var deletes = await inventory.WriteManifest("deletes", [inventory.Entry("position.parquet", IcebergFileContent.PositionDeletes),
            inventory.Entry("equality.parquet", IcebergFileContent.EqualityDeletes)], IcebergManifestContent.Deletes);
        await inventory.WriteList([deletes, data]);
        var table = await inventory.Load();
        var expected = await Collect(IcebergFileInspection.FilesAsync(table));
        var pages = await Collect(IcebergFileInspection.FilePagesAsync(table, new() { MaxFilesPerPage = 1 }));
        Assert.Equal(expected, pages.SelectMany(page => page.Files));
        Assert.Equal([IcebergFileContent.PositionDeletes, IcebergFileContent.EqualityDeletes, IcebergFileContent.Data],
            expected.Select(file => file.Content));
        Assert.All(expected, file => Assert.StartsWith(inventory.Prefix + "data/", file.FilePath));
        Assert.All(pages, page =>
        {
            Assert.Equal(table.Metadata.TableUuid, page.TableUuid);
            Assert.Equal(1002, page.SnapshotId);
            Assert.Single(page.Files);
        });
        Assert.All(inventory.Requests, request => Assert.Contains("/metadata/", request.Path));
        Assert.All(inventory.Requests.Where(request => request.Method == HttpMethod.Get), request =>
        {
            Assert.Equal(Tag, request.IfMatch);
            Assert.Equal("?versionId=" + Version, request.Query);
            Assert.InRange(request.To!.Value - request.From!.Value + 1, 1, 128);
        });
        Assert.False(Directory.Exists(inventory.Scratch));
        Assert.Equal(0, inventory.Remote.ReservedScratchBytes);
    }

    [Theory]
    [InlineData("s3://another-bucket/granted/table/data/private.parquet")]
    [InlineData("s3://inventory-bucket/granted/table-other/data/private.parquet")]
    [InlineData("s3://inventory-bucket/granted/table/../private.parquet")]
    [InlineData("s3://inventory-bucket/granted/table/%2e%2e/private.parquet")]
    [InlineData("s3://inventory-bucket/granted/table/data%2fprivate.parquet")]
    [InlineData("s3://inventory-bucket/granted/table/data/private.parquet?secret=credential")]
    [InlineData("file:///private/credential.parquet")]
    [InlineData("https://objects.invalid/private/credential.parquet")]
    public async Task S3FilePathsAreAuthorizedBeforeAnyRowIsYielded(string path)
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("bad", [inventory.Entry("bad.parquet") with
        { DataFile = inventory.Entry("bad.parquet").DataFile with { FilePath = path } }]);
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        await using var iterator = IcebergFileInspection.FilePagesAsync(table).GetAsyncEnumerator();
        var error = await Assert.ThrowsAsync<UnauthorizedAccessException>(() => iterator.MoveNextAsync().AsTask());
        Assert.DoesNotContain(path, error.ToString());
        Assert.All(inventory.Requests, request => Assert.StartsWith("/inventory-bucket/granted/table/metadata/", request.Path));
    }

    [Theory]
    [InlineData("list")]
    [InlineData("manifest")]
    [InlineData("position")]
    [InlineData("equality")]
    [InlineData("referenced")]
    [InlineData("relocated")]
    public async Task EveryMetadataDeleteAndRelocationBoundaryEnforcesConfinement(string boundary)
    {
        using var inventory = new Inventory(boundary == "relocated");
        string outside = "s3://inventory-bucket/outside/private-credential.parquet";
        var entry = inventory.Entry("one.parquet", boundary is "position" or "referenced" ? IcebergFileContent.PositionDeletes :
            boundary == "equality" ? IcebergFileContent.EqualityDeletes : IcebergFileContent.Data);
        if (boundary is "position" or "equality" or "relocated") entry = entry with { DataFile = entry.DataFile with { FilePath = outside } };
        if (boundary == "referenced") entry = entry with { DataFile = entry.DataFile with { ReferencedDataFile = outside } };
        var manifest = await inventory.WriteManifest("one", [entry],
            entry.DataFile.Content == IcebergFileContent.Data ? IcebergManifestContent.Data : IcebergManifestContent.Deletes);
        if (boundary == "manifest") manifest = manifest with { ManifestPath = outside };
        await inventory.WriteList([manifest]);
        if (boundary == "list") inventory.Metadata["snapshots"]![1]!["manifest-list"] = outside;
        var table = await inventory.Load();
        if (boundary == "list")
            Assert.Throws<UnauthorizedAccessException>(() => IcebergFileInspection.FilePagesAsync(table));
        else
        {
            await using var iterator = IcebergFileInspection.FilesAsync(table).GetAsyncEnumerator();
            var error = await Assert.ThrowsAsync<UnauthorizedAccessException>(() => iterator.MoveNextAsync().AsTask());
            Assert.DoesNotContain("private-credential", error.ToString());
        }
        Assert.All(inventory.Requests, request => Assert.StartsWith("/inventory-bucket/granted/table/metadata/", request.Path));
    }

    [Fact]
    public async Task S3CanonicalObjectIdentitiesDetectAliasesAcrossPagesAndManifests()
    {
        using var inventory = new Inventory();
        var first = await inventory.WriteManifest("first", [inventory.Entry("same.parquet"), inventory.Entry("middle.parquet")]);
        var second = await inventory.WriteManifest("second", [inventory.Entry("%73ame.parquet")]);
        await inventory.WriteList([first, second]);
        var table = await inventory.Load();
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            new() { MaxFilesPerPage = 1 })));
        Assert.Contains("Duplicate live", error.Message);
        await inventory.WriteList([first, first with { ManifestPath = first.ManifestPath.Replace("first.avro", "%66irst.avro", StringComparison.Ordinal) }]);
        error = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilesAsync(table)));
        Assert.Contains("duplicate Iceberg manifest", error.Message);
        Assert.DoesNotContain(inventory.Prefix, error.ToString());
    }

    [Fact]
    public async Task S3PagesAndExactIndexesKeepTheirIndependentLimits()
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("pages", Enumerable.Range(0, 17).Select(i => inventory.Entry($"file-{i:D2}.parquet")));
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        var options = new IcebergFilePageOptions { MaxFilesPerPage = 3, MaxBytesPerPage = 1000 };
        var pages = await Collect(IcebergFileInspection.FilePagesAsync(table, options));
        Assert.Equal(17, pages.Sum(page => page.Files.Count));
        Assert.All(pages, page =>
        {
            Assert.InRange(page.Files.Count, 1, options.MaxFilesPerPage);
            Assert.InRange(page.EstimatedBytes, 1, options.MaxBytesPerPage);
        });
        var fileError = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            options with { MaxFileIndexBytes = 1 })));
        Assert.Contains("file index", fileError.Message);
        var manifestError = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            options with { MaxManifestIndexBytes = 1 })));
        Assert.Contains("manifest index", manifestError.Message);
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            options with { MaxBytesPerPage = 256 })));
    }

    [Theory]
    [InlineData("etag")]
    [InlineData("version")]
    [InlineData("range")]
    [InlineData("length")]
    [InlineData("changed")]
    [InlineData("extra")]
    public async Task S3InventoryRejectsChangingOrInexactManifestRangesBeforeYield(string corruption)
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("one", [inventory.Entry("one.parquet")]);
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        inventory.ChangeResponse = (request, response) =>
        {
            if (!request.Path.EndsWith("/one.avro", StringComparison.Ordinal) || request.Method != HttpMethod.Get || request.From != 128) return;
            switch (corruption)
            {
                case "etag": response.Headers.ETag = new("\"private-changed-etag\""); break;
                case "version": response.Headers.Remove("x-amz-version-id"); response.Headers.Add("x-amz-version-id", "private-changed-version"); break;
                case "range": response.Content.Headers.ContentRange = new(129, request.To!.Value, manifest.ManifestLength); break;
                case "length": response.Content.Headers.ContentLength = 1; break;
                case "changed": response.StatusCode = HttpStatusCode.PreconditionFailed; break;
                case "extra":
                    response.Content = new ByteArrayContent(new byte[129]);
                    response.Content.Headers.ContentLength = 128;
                    response.Content.Headers.ContentRange = new(128, 255, manifest.ManifestLength);
                    break;
            }
        };
        await using var iterator = IcebergFileInspection.FilePagesAsync(table).GetAsyncEnumerator();
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => iterator.MoveNextAsync().AsTask());
        Assert.DoesNotContain("private", error.ToString());
        Assert.Null(error.InnerException);
        Assert.False(Directory.Exists(inventory.Scratch));
    }

    [Theory]
    [InlineData("size")]
    [InlineData("spec")]
    [InlineData("truncated-manifest")]
    [InlineData("truncated-list")]
    [InlineData("unsupported-format")]
    public async Task S3InventoryRejectsMalformedManifestMetadataWithRedactedErrors(string corruption)
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("one", [inventory.Entry("private-secret.parquet")]);
        if (corruption == "size") manifest = manifest with { ManifestLength = manifest.ManifestLength + 1 };
        if (corruption == "spec") manifest = manifest with { PartitionSpecId = 999 };
        if (corruption == "truncated-manifest")
        {
            inventory.Objects["metadata/one.avro"] = inventory.Objects["metadata/one.avro"][..^1];
            manifest = manifest with { ManifestLength = manifest.ManifestLength - 1 };
        }
        if (corruption == "unsupported-format")
        {
            byte[] bytes = inventory.Objects["metadata/one.avro"];
            int offset = bytes.AsSpan().IndexOf("PARQUET"u8);
            Assert.True(offset >= 0);
            "PRIVATE"u8.CopyTo(bytes.AsSpan(offset));
        }
        await inventory.WriteList([manifest]);
        if (corruption == "truncated-list") inventory.Objects["metadata/snap-1002-1.avro"] = inventory.Objects["metadata/snap-1002-1.avro"][..^1];
        var table = await inventory.Load();
        await using var iterator = IcebergFileInspection.FilesAsync(table).GetAsyncEnumerator();
        Exception error = corruption == "unsupported-format"
            ? await Assert.ThrowsAsync<NotSupportedException>(() => iterator.MoveNextAsync().AsTask())
            : await Assert.ThrowsAsync<InvalidDataException>(() => iterator.MoveNextAsync().AsTask());
        Assert.DoesNotContain("PRIVATE", error.ToString());
        Assert.DoesNotContain("private-secret", error.ToString());
        Assert.Null(error.InnerException);
    }

    [Fact]
    public async Task S3TransportFailuresCannotLeakPathsOrCredentials()
    {
        using var inventory = new Inventory();
        await inventory.WriteList([]);
        var table = await inventory.Load();
        inventory.ChangeResponse = (_, _) => throw new HttpRequestException("s3://private-bucket/secret-path?credential=private-secret");
        var error = await Assert.ThrowsAsync<IOException>(() => Collect(IcebergFileInspection.FilesAsync(table)));
        Assert.DoesNotContain("private", error.ToString());
        Assert.Null(error.InnerException);
    }

    [Fact]
    public async Task S3CredentialProviderFailuresCannotLeakTheirDetails()
    {
        using var inventory = new Inventory();
        await inventory.WriteList([]);
        var table = await inventory.Load();
        inventory.CredentialFailure = new UnauthorizedAccessException("private-secret for s3://private-bucket/secret-path");
        var error = await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Collect(IcebergFileInspection.FilesAsync(table)));
        Assert.DoesNotContain("private", error.ToString());
        Assert.Null(error.InnerException);
    }

    [Fact]
    public async Task S3SelectionIsImmutableAndEarlyDisposalOrCancellationStopsLaterManifestReads()
    {
        using var inventory = new Inventory();
        var first = await inventory.WriteManifest("first", [inventory.Entry("first.parquet"), inventory.Entry("next.parquet")]);
        var later = await inventory.WriteManifest("later", [inventory.Entry("later.parquet")]);
        await inventory.WriteList([first, later]);
        var table = await inventory.Load();
        using var cancellation = new CancellationTokenSource();
        var pages = IcebergFileInspection.FilePagesAsync(table, new() { MaxFilesPerPage = 1 }, cancellationToken: cancellation.Token);
        inventory.Metadata["table-uuid"] = Guid.NewGuid().ToString();
        inventory.Metadata["current-snapshot-id"] = 1001;
        inventory.SaveMetadata();
        await using (var iterator = pages.GetAsyncEnumerator())
        {
            Assert.True(await iterator.MoveNextAsync());
            Assert.Equal(table.Metadata.TableUuid, iterator.Current.TableUuid);
            Assert.Equal(1002, iterator.Current.SnapshotId);
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => iterator.MoveNextAsync().AsTask());
        }
        await using (var iterator = IcebergFileInspection.FilePagesAsync(table, new() { MaxFilesPerPage = 1 }).GetAsyncEnumerator())
            Assert.True(await iterator.MoveNextAsync());
        Assert.DoesNotContain(inventory.Requests, request => request.Path.EndsWith("/later.avro", StringComparison.Ordinal));
        Assert.False(Directory.Exists(inventory.Scratch));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CustomFileIOCannotClaimInventoryAuthorizationThroughReadLeasesOrRelocation(bool relocated)
    {
        using var inventory = new Inventory();
        await inventory.WriteList([]);
        var unknown = new UnknownFiles(inventory.Files);
        IIcebergFileIO files = relocated ? new IcebergMappedFileIO(unknown, inventory.Prefix, inventory.Prefix) : unknown;
        var table = await inventory.Load(files);
        int reads = inventory.Requests.Count;
        Assert.Throws<NotSupportedException>(() => IcebergFileInspection.FilesAsync(table));
        Assert.Throws<NotSupportedException>(() => IcebergFileInspection.FilePagesAsync(table));
        Assert.Equal(reads, inventory.Requests.Count);
    }

    private sealed class UnknownFiles(IIcebergFileIO inner) : IIcebergLocalReadSource
    {
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default) => inner.OpenReadAsync(location, cancellationToken);
        public IIcebergLocalReadSession CreateReadSession() => throw new NotSupportedException();
    }

    private sealed record Request(HttpMethod Method, string Path, string Query, long? From, long? To, string? IfMatch);
    private sealed class Inventory : IDisposable
    {
        private readonly string root = Directory.CreateTempSubdirectory("qengine-remote-inventory-").FullName;
        private readonly HttpClient http;
        private readonly IcebergManifestWriter writer = new(new() { Codec = "null", TargetBlockBytes = 16 * 1024 });
        public string Prefix { get; }
        public string Scratch => Path.Combine(root, "unused-scratch");
        public Dictionary<string, byte[]> Objects { get; } = new(StringComparer.Ordinal);
        public List<Request> Requests { get; } = [];
        public Action<Request, HttpResponseMessage>? ChangeResponse { get; set; }
        public Exception? CredentialFailure { get; set; }
        public IcebergS3FileIO Remote { get; }
        public IIcebergFileIO Files { get; }
        public JsonObject Metadata { get; }

        public Inventory(bool relocated = false)
        {
            Prefix = relocated ? OriginalPrefix : StoragePrefix;
            Metadata = JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes/metadata/v3.metadata.json"))
                .Replace(OriginalPrefix, Prefix, StringComparison.Ordinal).Replace(OriginalPrefix[..^1], Prefix[..^1], StringComparison.Ordinal))!.AsObject();
            http = new HttpClient(new Handler(this));
            Remote = new(http, new Uri("https://objects.example/"), "us-east-1", [new("inventory-bucket", "granted/table/")],
                new Credentials(this), new(Scratch) { MaxRetries = 0, MaxRangeBytes = 128 });
            Files = relocated ? new IcebergMappedFileIO(Remote, Prefix, StoragePrefix) : Remote;
        }

        public IcebergManifestWriteEntry Entry(string name, IcebergFileContent content = IcebergFileContent.Data,
            IcebergEntryStatus status = IcebergEntryStatus.Added) => new(status, 1002, 2, 2, new()
            {
                FilePath = Prefix + "data/" + name, Content = content, FileFormat = "PARQUET", FileSizeInBytes = 100, RecordCount = 1,
                Partition = new Dictionary<int, object?>(), EqualityIds = content == IcebergFileContent.EqualityDeletes ? [1] : null
            });

        public async Task<IcebergManifest> WriteManifest(string name, IEnumerable<IcebergManifestWriteEntry> entries,
            IcebergManifestContent content = IcebergManifestContent.Data)
        {
            var metadata = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(Metadata.ToJsonString()));
            using var output = new MemoryStream();
            var manifest = await writer.WriteManifestAsync(output, Prefix + "metadata/" + name + ".avro", metadata.CurrentSchema,
                metadata.PartitionSpecs[0], content, 1002, 2, entries);
            Objects["metadata/" + name + ".avro"] = output.ToArray();
            return manifest;
        }
        public async Task WriteList(IEnumerable<IcebergManifest> manifests)
        {
            using var output = new MemoryStream();
            await writer.WriteManifestListAsync(output, 1002, 1001, 2, manifests);
            Objects["metadata/snap-1002-1.avro"] = output.ToArray();
        }
        public void SaveMetadata() => Objects["metadata/current.json"] = Encoding.UTF8.GetBytes(Metadata.ToJsonString());
        public async Task<IcebergTable> Load(IIcebergFileIO? files = null)
        {
            SaveMetadata();
            return await IcebergTable.LoadAsync(files ?? Files, Prefix + "metadata/current.json");
        }
        public void Dispose() { Remote.Dispose(); http.Dispose(); Directory.Delete(root, recursive: true); }

        private sealed class Credentials(Inventory inventory) : IIcebergS3CredentialProvider
        {
            public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (inventory.CredentialFailure is { } error) throw error;
                return ValueTask.FromResult(new IcebergS3Credentials("FAKEINVENTORYACCESS", "private-credential-secret"));
            }
        }
        private sealed class Handler(Inventory inventory) : HttpMessageHandler
        {
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage message, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var uri = message.RequestUri!;
                var range = message.Headers.Range?.Ranges.Single();
                var request = new Request(message.Method, uri.AbsolutePath, uri.Query, range?.From, range?.To,
                    message.Headers.IfMatch.SingleOrDefault()?.ToString());
                inventory.Requests.Add(request);
                string key = Uri.UnescapeDataString(uri.AbsolutePath["/inventory-bucket/granted/table/".Length..]);
                Assert.StartsWith("metadata/", key);
                byte[] data = inventory.Objects[key];
                long start = range?.From ?? 0, end = range?.To ?? data.Length - 1;
                var response = new HttpResponseMessage(message.Method == HttpMethod.Head ? HttpStatusCode.OK : HttpStatusCode.PartialContent)
                { Content = new ByteArrayContent(message.Method == HttpMethod.Head ? [] : data[(int)start..((int)end + 1)]), RequestMessage = message };
                response.Headers.ETag = new EntityTagHeaderValue(Tag);
                response.Headers.Add("x-amz-version-id", Version);
                response.Content.Headers.ContentLength = message.Method == HttpMethod.Head ? data.Length : end - start + 1;
                if (message.Method != HttpMethod.Head) response.Content.Headers.ContentRange = new(start, end, data.Length);
                inventory.ChangeResponse?.Invoke(request, response);
                return Task.FromResult(response);
            }
        }
    }

    private static async Task<List<T>> Collect<T>(IAsyncEnumerable<T> source)
    {
        List<T> result = [];
        await foreach (var item in source) result.Add(item);
        return result;
    }
}
